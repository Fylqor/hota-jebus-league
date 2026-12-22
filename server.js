require('dotenv').config();
const express = require('express');
const { Pool } = require('pg');
const cron = require('node-cron');
const { Telegraf } = require('telegraf');
const WebSocket = require('ws');

const app = express();
app.use(express.json());
app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  next();
});

const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
const tgBot = process.env.TELEGRAM_BOT_TOKEN ? new Telegraf(process.env.TELEGRAM_BOT_TOKEN) : null;

app.get('/', (req, res) => res.json({ status: 'ok', project: 'HoMM3 Jebus Cross League API' }));

app.get('/api/season/current', async (req, res) => {
  try {
    const s = (await pool.query('SELECT * FROM seasons WHERE is_active = TRUE LIMIT 1')).rows[0];
    const bounties = (await pool.query("SELECT * FROM bounties WHERE season_id = $1 AND status = 'open' ORDER BY id DESC", [s?.id])).rows;
    res.json({ season: s, bounties });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

function startDonationAlertsListener() {
  if (!process.env.DA_CENTRIFUGO_TOKEN) return;
  const ws = new WebSocket('wss://centrifugo.' + 'donationalerts.com' + '/connection/websocket');

  ws.on('open', () => {
    ws.send(JSON.stringify({ params: { token: process.env.DA_CENTRIFUGO_TOKEN }, id: 1 }));
  });

  ws.on('message', async (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.id === 1 && msg.result?.client) {
        ws.send(JSON.stringify({ method: 1, params: { channel: '$alerts:donation' }, id: 2 }));
        return;
      }
      const d = msg.result?.data?.data;
      if (!d || !d.amount_in_user_currency) return;

      const amountRub = Number(d.amount_in_user_currency);
      const text = (d.message || '').trim();
      const upperText = text.toUpperCase();

      const isTicket = upperText.includes('#БИЛЕТ_');
      const isFund = upperText.includes('#ФОНД');
      const isChallenge = upperText.includes('#ЧЕЛЛЕНДЖ');
      if (!isTicket && !isFund && !isChallenge) return;

      const seasonRes = await pool.query('SELECT id FROM seasons WHERE is_active = TRUE LIMIT 1');
      if (seasonRes.rows.length === 0) return;
      const seasonId = seasonRes.rows[0].id;

      const dupCheck = await pool.query('SELECT id FROM transactions WHERE external_tx_id = $1', [`da_${d.id}`]);
      if (dupCheck.rows.length > 0) return;

      const netAmount = amountRub * 0.75;

      if (isTicket) {
        let targetLeague = null;
        if (upperText.includes('#БИЛЕТ_БРОНЗА') && amountRub >= 25) targetLeague = 'bronze';
        if (upperText.includes('#БИЛЕТ_СЕРЕБРО') && amountRub >= 100) targetLeague = 'silver';
        if (upperText.includes('#БИЛЕТ_ЗОЛОТО') && amountRub >= 150) targetLeague = 'gold';
        if (!targetLeague) return;

        const userRes = await pool.query('SELECT id, telegram_id, referred_by_user_id FROM users WHERE LOWER(username) = LOWER($1) OR LOWER(hota_nickname) = LOWER($1)', [d.username.trim()]);
        const user = userRes.rows[0];

        await pool.query(
          'INSERT INTO transactions (season_id, user_id, source, external_tx_id, amount_rub, added_to_pool_rub, pass_tier, donor_name, message) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)',
          [seasonId, user?.id || null, 'donationalerts', `da_${d.id}`, amountRub, netAmount, targetLeague, d.username, text]
        );
        await pool.query('UPDATE seasons SET total_prize_pool = total_prize_pool + $1 WHERE id = $2', [netAmount, seasonId]);

        if (user) {
          await pool.query('UPDATE season_players SET league = $1, is_ticket_active = TRUE, cycles_in_league = 1 WHERE season_id = $2 AND user_id = $3', [targetLeague, seasonId, user.id]);
          if (user.referred_by_user_id) {
            await pool.query('UPDATE users SET partner_balance_rub = partner_balance_rub + $1 WHERE id = $2', [amountRub * 0.10, user.referred_by_user_id]);
          }
          if (user.telegram_id && tgBot) {
            tgBot.telegram.sendMessage(user.telegram_id, ` Билет (${targetLeague.toUpperCase()}, ${amountRub} ₽) активирован! Доступ открыт на 2 цикла.`).catch(console.error);
          }
        }
        return;
      }

      if (amountRub < 200) return;

      const txRes = await pool.query(
        'INSERT INTO transactions (season_id, source, external_tx_id, amount_rub, added_to_pool_rub, donor_name, message) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id',
        [seasonId, 'donationalerts', `da_${d.id}`, amountRub, isChallenge ? 0 : netAmount, d.username, text]
      );

      if (isChallenge) {
        await pool.query('INSERT INTO bounties (season_id, transaction_id, creator_name, description, reward_rub) VALUES ($1, $2, $3, $4, $5)', [seasonId, txRes.rows[0].id, d.username, text, netAmount]);
      } else if (isFund) {
        await pool.query('UPDATE seasons SET total_prize_pool = total_prize_pool + $1 WHERE id = $2', [netAmount, seasonId]);
      }
    } catch (err) {
      console.error('DA message error:', err.message);
    }
  });

  ws.on('close', () => setTimeout(startDonationAlertsListener, 5000));
  ws.on('error', (err) => console.error('DA WS error:', err.message));
}
app.post('/api/matches/:id/finish', async (req, res) => {
  const { winnerId, gameDay } = req.body;
  const matchId = req.params.id;
  if (Number(gameDay) < 112) {
    await pool.query("UPDATE matches SET status = 'disputed' WHERE id = $1", [matchId]);
    return res.json({ status: 'disputed', reason: 'Слишком ранний день победы. Отправлено судье.' });
  }

  const match = (await pool.query('SELECT * FROM matches WHERE id = $1', [matchId])).rows[0];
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
if (tgBot) {
  tgBot.start(async (ctx) => {
    const parts = ctx.message.text.split(' ');
    const hotaNick = parts[1] ? parts[1].trim() : (ctx.from.username || 'Player_' + ctx.from.id);
    const tgId = ctx.from.id;
    const tgUser = ctx.from.username || '';

    try {
      const existing = await pool.query('SELECT id, hota_nickname FROM users WHERE telegram_id = $1', [tgId]);
      if (existing.rows.length > 0) {
        return ctx.reply(`Вы уже привязаны как ${existing.rows[0].hota_nickname}!\n\nЧтобы привязать Twitch-канал, отправьте команду:\n/twitch ваш_ник_на_twitch`);
      }

      const newUser = await pool.query(
        'INSERT INTO users (username, password_hash, telegram_id, telegram_username, hota_nickname, referral_code) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id',
        [hotaNick, 'tg_auth', tgId, tgUser, hotaNick, hotaNick.toUpperCase()]
      );

      const season = (await pool.query('SELECT id FROM seasons WHERE is_active = TRUE LIMIT 1')).rows[0];
      if (season) {
        await pool.query('INSERT INTO season_players (season_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [season.id, newUser.rows[0].id]);
      }

      ctx.reply(` Аккаунт ${hotaNick} успешно зарегистрирован и привязан к Telegram!\n\n Если у вас есть Twitch, привяжите его командой:\n/twitch ссылка_на_канал`);
    } catch (e) {
      ctx.reply('Ошибка привязки (возможно, этот ник уже занят). Попробуйте: /start ДругойНик');
    }
  });

  tgBot.command('twitch', async (ctx) => {
    const raw = ctx.message.text.replace('/twitch', '').trim();
    if (!raw) return ctx.reply('Укажите ник или ссылку после команды. Пример:\n/twitch fylqor');

    const twitchUrl = raw.startsWith('http') ? raw : ('https://www.' + 'twitch.tv' + '/' + raw.replace('@', ''));
    await pool.query('UPDATE users SET is_streamer = TRUE, stream_url = $1 WHERE telegram_id = $2', [twitchUrl, ctx.from.id]);
    ctx.reply(` Канал Twitch успешно привязан: ${twitchUrl}\nТеперь ваш статус стримера отображается в лиге!`);
  });

  tgBot.launch().catch(console.error);
}
app.listen(process.env.PORT || 3000, () => console.log('Server running'));




