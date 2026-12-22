require('dotenv').config();
const express = require('express');
const crypto = require('crypto');
const { Pool } = require('pg');
const cron = require('node-cron');
const { Telegraf } = require('telegraf');
const { Client, GatewayIntentBits, ChannelType, PermissionsBitField } = require('discord.js');
const Centrifuge = require('centrifuge');
const WebSocket = require('ws');

const app = express();
app.use(express.json({ verify: (req, res, buf) => { req.rawBody = buf; } }));

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const tgBot = new Telegraf(process.env.TELEGRAM_BOT_TOKEN);
const discordClient = new Client({ intents: [GatewayIntentBits.Guilds] });

if (process.env.DISCORD_BOT_TOKEN) {
  discordClient.login(process.env.DISCORD_BOT_TOKEN).catch(console.error);
}

app.get('/', (req, res) => res.json({ status: 'ok', project: 'HoMM3 Jebus Cross League API' }));

app.post('/api/webhooks/tribute', async (req, res) => {
  const signature = req.headers['trbt-signature'];
  const expectedSig = crypto.createHmac('sha256', process.env.TRIBUTE_API_KEY || '').update(req.rawBody).digest('hex');
  if (signature !== expectedSig) return res.status(401).json({ error: 'Invalid signature' });

  const { name, payload } = req.body;
  if (name !== 'new_digital_product') return res.sendStatus(200);

  const { telegram_user_id, product_id, amount, transaction_id } = payload;
  const amountRub = Number(amount);
  const toPrizePool = amountRub * 0.75;

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const dupCheck = await client.query('SELECT id FROM transactions WHERE external_tx_id = $1', [transaction_id]);
    if (dupCheck.rows.length > 0) { await client.query('ROLLBACK'); return res.sendStatus(200); }

    const userRes = await client.query('SELECT id, referred_by_user_id FROM users WHERE telegram_id = $1', [telegram_user_id]);
    if (userRes.rows.length === 0) throw new Error('User not found');
    const user = userRes.rows[0];

    const seasonRes = await client.query('SELECT id FROM seasons WHERE is_active = TRUE LIMIT 1');
    const seasonId = seasonRes.rows[0].id;

    await client.query(
      'INSERT INTO transactions (season_id, user_id, source, external_tx_id, amount_rub, added_to_pool_rub, pass_tier) VALUES ($1, $2, $3, $4, $5, $6, $7)',
      [seasonId, user.id, 'tribute', transaction_id, amountRub, toPrizePool, product_id]
    );
    await client.query('UPDATE seasons SET total_prize_pool = total_prize_pool + $1 WHERE id = $2', [toPrizePool, seasonId]);

    let targetLeague = product_id === 'silver_pass' ? 'silver' : product_id === 'gold_pass' ? 'gold' : 'bronze';
    await client.query('UPDATE season_players SET league = $1, is_ticket_active = TRUE, cycles_in_league = 1 WHERE season_id = $2 AND user_id = $3', [targetLeague, seasonId, user.id]);

    if (user.referred_by_user_id) {
      await client.query('UPDATE users SET partner_balance_rub = partner_balance_rub + $1 WHERE id = $2', [amountRub * 0.10, user.referred_by_user_id]);
    }
    await client.query('COMMIT');

    if (process.env.TELEGRAM_BOT_TOKEN) {
      await tgBot.telegram.sendMessage(telegram_user_id, `Оплата билета (${amountRub} руб) подтверждена! Доступ в лигу открыт (действует 2 цикла).`);
    }
    res.sendStatus(200);
  } catch (err) {
    await client.query('ROLLBACK');
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});
function startDonationAlertsListener() {
  if (!process.env.DA_CENTRIFUGO_TOKEN) return;
  const centrifuge = new Centrifuge('wss://https://donationalerts.com', { websocket: WebSocket });
  centrifuge.setToken(process.env.DA_CENTRIFUGO_TOKEN);

  centrifuge.subscribe('$alerts:donation', async (message) => {
    const d = message.data;
    const amountRub = Number(d.amount_in_user_currency);
    if (amountRub < 200) return;

    const netAmount = amountRub * 0.75;
    const text = d.message || '';
    const isChallenge = text.toLowerCase().includes('#челлендж');

    const seasonRes = await pool.query('SELECT id FROM seasons WHERE is_active = TRUE LIMIT 1');
    if (seasonRes.rows.length === 0) return;
    const seasonId = seasonRes.rows[0].id;

    const txRes = await pool.query(
      'INSERT INTO transactions (season_id, source, external_tx_id, amount_rub, added_to_pool_rub, donor_name, message) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id',
      [seasonId, 'donationalerts', `da_${d.id}`, amountRub, isChallenge ? 0 : netAmount, d.username, text]
    );

    if (isChallenge) {
      await pool.query('INSERT INTO bounties (season_id, transaction_id, creator_name, description, reward_rub) VALUES ($1, $2, $3, $4, $5)', [seasonId, txRes.rows[0].id, d.username, text, netAmount]);
    } else {
      await pool.query('UPDATE seasons SET total_prize_pool = total_prize_pool + $1 WHERE id = $2', [netAmount, seasonId]);
    }
  });
  centrifuge.connect();
}

app.post('/api/matches/:id/finish', async (req, res) => {
  const { winnerId, gameDay } = req.body;
  const matchId = req.params.id;
  if (Number(gameDay) < 112) {
    await pool.query("UPDATE matches SET status = 'disputed' WHERE id = $1", [matchId]);
    return res.json({ status: 'disputed', reason: 'Слишком ранний день победы. Отправлено судье.' });
  }

  const matchRes = await pool.query('SELECT * FROM matches WHERE id = $1', [matchId]);
  const match = matchRes.rows[0];
  const loserId = match.red_player_id === winnerId ? match.blue_player_id : match.red_player_id;

  const pWin = (await pool.query('SELECT * FROM season_players WHERE season_id = $1 AND user_id = $2', [match.season_id, winnerId])).rows[0];
  const pLose = (await pool.query('SELECT * FROM season_players WHERE season_id = $1 AND user_id = $2', [match.season_id, loserId])).rows[0];

  const kFactor = pWin.is_calibrated ? 32 : 64;
  const eloDelta = Math.round(kFactor * (1 - (1 / (1 + Math.pow(10, (pLose.elo_rating - pWin.elo_rating) / 400)))));

  const winCalibrated = (pWin.matches_played + 1) >= 10;
  const winLeague = (!pWin.is_calibrated && winCalibrated) ? 'bronze' : pWin.league;
  await pool.query('UPDATE season_players SET elo_rating = elo_rating + $1, matches_played = matches_played + 1, wins = wins + 1, is_calibrated = $2, league = $3 WHERE id = $4', [eloDelta, winCalibrated, winLeague, pWin.id]);

  const loseCalibrated = (pLose.matches_played + 1) >= 10;
  const loseLeague = (!pLose.is_calibrated && loseCalibrated) ? 'bronze' : pLose.league;
  await pool.query('UPDATE season_players SET elo_rating = GREATEST(800, elo_rating - $1), matches_played = matches_played + 1, losses = losses + 1, is_calibrated = $2, league = $3 WHERE id = $4', [eloDelta, loseCalibrated, loseLeague, pLose.id]);

  await pool.query("UPDATE matches SET status = 'completed', winner_id = $1, elo_delta = $2, finished_at = NOW() WHERE id = $3", [winnerId, eloDelta, matchId]);
  res.json({ status: 'completed', eloDelta });
});

async function processLeagueCycleEnd(leagueName) {
  const seasonRes = await pool.query('SELECT id FROM seasons WHERE is_active = TRUE LIMIT 1');
  if (seasonRes.rows.length === 0) return;
  const seasonId = seasonRes.rows[0].id;

  const players = (await pool.query('SELECT sp.*, u.telegram_id FROM season_players sp JOIN users u ON u.id = sp.user_id WHERE sp.season_id = $1 AND sp.league = $2 AND sp.is_ticket_active = TRUE ORDER BY sp.elo_rating DESC', [seasonId, leagueName])).rows;

  for (let i = 0; i < players.length; i++) {
    const p = players[i];
    if (i + 1 <= 5 && leagueName !== 'gold') {
      const nextLeague = leagueName === 'bronze' ? 'silver' : 'gold';
      await pool.query('UPDATE season_players SET league = $1, cycles_in_league = 1, is_ticket_active = FALSE WHERE id = $2', [nextLeague, p.id]);
    } else if (p.cycles_in_league === 1) {
      await pool.query('UPDATE season_players SET cycles_in_league = 2 WHERE id = $1', [p.id]);
    } else {
      const downLeague = leagueName === 'gold' ? 'silver' : leagueName === 'silver' ? 'bronze' : 'calibration';
      await pool.query('UPDATE season_players SET league = $1, is_calibrated = $2, matches_played = 0, cycles_in_league = 1, is_ticket_active = FALSE WHERE id = $3', [downLeague, downLeague !== 'calibration', p.id]);
    }
  }
}

cron.schedule('59 23 * * 0', () => processLeagueCycleEnd('bronze'), { timezone: 'Europe/Moscow' });
startDonationAlertsListener();
if (process.env.TELEGRAM_BOT_TOKEN) tgBot.launch().catch(console.error);
app.listen(process.env.PORT || 3000, () => console.log('Server running'));
