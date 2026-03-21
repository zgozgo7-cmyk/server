const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;

/** Answer timer when a player claims the buzz (opposite team had buzzed). */
const CLAIM_BUZZ_ANSWER_SECONDS = 13;

/** Steals (CLAIM_BUZZ) per team for the whole session; shared by all players on that team. */
const STEALS_PER_TEAM = 3;

/** Max steal pool size manager can set (per team). */
const MAX_STEAL_POOL = 99;

/** Hold: trailing team can use once per 10 seconds, 2 times per session. */
const HOLD_SECONDS = 10;
const HOLD_USES_PER_TEAM = 2;

/** Max hold pool size manager can set (per team). */
const MAX_HOLD_POOL = 99;

// Game state
const state = {
    buzzEnabled: false,
  current: null, // { team, name, responderId, turnEndsAt, duration }
    scores: { A: 0, B: 0 },
  timerDuration: 10, // seconds
  teamNames: { A: "Team A", B: "Team B" },
  /** Pool size (denominator in UI); manager can change via SET_STEAL_POOL. */
  stealsBudget: { A: STEALS_PER_TEAM, B: STEALS_PER_TEAM },
  stealsRemaining: { A: STEALS_PER_TEAM, B: STEALS_PER_TEAM },
  /** When hold is active for a team, they cannot BUZZ/CLAIM_BUZZ until this timestamp. */
  holdUntil: { A: 0, B: 0 },
  /** Hold pressed before buzz enabled: apply when ENABLE_BUZZ happens. */
  holdArmed: { A: false, B: false },
  /** Hold uses remaining per team (shared by all players on that team). */
  holdRemainingUses: { A: HOLD_USES_PER_TEAM, B: HOLD_USES_PER_TEAM },
  /** Hold pool size (denominator in UI); manager can change via SET_HOLD_POOL. */
  holdBudget: { A: HOLD_USES_PER_TEAM, B: HOLD_USES_PER_TEAM },
  /** Per-player correct answers by team and name key. */
  playerScores: { A: {}, B: {} },
};

// Teams and members
const teams = {
  A: [], // Array of { id, name, socketId }
  B: []
};

const clients = new Map(); // socketId -> { id, role, team, name }
let nextId = 1;
let turnTimer = null;

function broadcast(event, data) {
  io.emit(event, data);
}

function playerKey(name) {
  return String(name ?? "").trim().toLowerCase();
}

function ensurePlayerScore(team, name) {
  if (team !== "A" && team !== "B") return null;
  const key = playerKey(name);
  if (!key) return null;
  if (!state.playerScores[team][key]) {
    state.playerScores[team][key] = { name: String(name).trim(), correct: 0 };
  } else {
    // Keep latest casing from user input.
    state.playerScores[team][key].name = String(name).trim();
  }
  return state.playerScores[team][key];
}

function playerScoresForTeam(team) {
  return Object.values(state.playerScores[team]).sort((a, b) => {
    if (b.correct !== a.correct) return b.correct - a.correct;
    return a.name.localeCompare(b.name);
  });
}

function snapshot() {
    return {
        type: "STATE",
        buzzEnabled: state.buzzEnabled,
        current: state.current,
        scores: state.scores,
    timerDuration: state.timerDuration,
    teamNames: { ...state.teamNames },
    stealsBudget: { ...state.stealsBudget },
    stealsRemaining: { ...state.stealsRemaining },
    holdUntil: { ...state.holdUntil },
    holdArmed: { ...state.holdArmed },
    holdRemainingUses: { ...state.holdRemainingUses },
    holdBudget: { ...state.holdBudget },
    playerScores: {
      A: playerScoresForTeam("A"),
      B: playerScoresForTeam("B"),
    },
    teams: {
      A: teams.A.map(m => ({ id: m.id, name: m.name })),
      B: teams.B.map(m => ({ id: m.id, name: m.name }))
    },
        serverTime: Date.now(),
    };
}

function endTurn(reason) {
  if (turnTimer) {
    clearTimeout(turnTimer);
    turnTimer = null;
  }

    state.current = null;
    state.buzzEnabled = false;

  broadcast("TURN_ENDED", { reason });
  broadcast("STATE", snapshot());
}

function resetAllSettingsAndScores() {
  if (turnTimer) {
    clearTimeout(turnTimer);
    turnTimer = null;
  }

  state.current = null;
  state.buzzEnabled = false;

  state.scores.A = 0;
  state.scores.B = 0;
  state.teamNames.A = "Team A";
  state.teamNames.B = "Team B";
  state.timerDuration = 10;

  state.stealsBudget.A = STEALS_PER_TEAM;
  state.stealsBudget.B = STEALS_PER_TEAM;
  state.stealsRemaining.A = STEALS_PER_TEAM;
  state.stealsRemaining.B = STEALS_PER_TEAM;

  state.holdBudget.A = HOLD_USES_PER_TEAM;
  state.holdBudget.B = HOLD_USES_PER_TEAM;
  state.holdRemainingUses.A = HOLD_USES_PER_TEAM;
  state.holdRemainingUses.B = HOLD_USES_PER_TEAM;
  state.holdUntil.A = 0;
  state.holdUntil.B = 0;
  state.holdArmed.A = false;
  state.holdArmed.B = false;

  state.playerScores.A = {};
  state.playerScores.B = {};

  broadcast("TURN_ENDED", { reason: "reset_all_settings" });
  broadcast("STATE", snapshot());
}

function startTurn({ team, name, responderId, answerSeconds }) {
  const seconds =
    Number.isFinite(answerSeconds) && answerSeconds > 0 && answerSeconds <= 300
      ? Math.floor(answerSeconds)
      : state.timerDuration;
  const durationMs = seconds * 1000;
    const turnEndsAt = Date.now() + durationMs;

  state.current = { team, name, responderId, turnEndsAt, duration: seconds };
    state.buzzEnabled = false;

  broadcast("TURN_STARTED", { current: state.current });
  broadcast("STATE", snapshot());

    if (turnTimer) clearTimeout(turnTimer);
    turnTimer = setTimeout(() => endTurn("timeout"), durationMs);
}

io.on('connection', (socket) => {
    const id = String(nextId++);
  clients.set(socket.id, { id, role: "unknown", team: null, name: null });

  socket.emit("HELLO", { id });
  socket.emit("STATE", snapshot());

  socket.on('disconnect', () => {
    const me = clients.get(socket.id);
    if (me) {
      // Remove from team
      if (me.team && teams[me.team]) {
        teams[me.team] = teams[me.team].filter(m => m.id !== me.id);
      }
      
      // If responder disconnects during turn => end it
      if (state.current && state.current.responderId === me.id) {
        endTurn("responder_disconnected");
      }
      
      clients.delete(socket.id);
      broadcast("STATE", snapshot());
        }
  });

  socket.on('message', (msg) => {
    const me = clients.get(socket.id);
        if (!me) return;

        // Register (manager/player)
        if (msg.type === "REGISTER") {
            me.role = msg.role === "manager" ? "manager" : "player";
      
      if (msg.role === "player") {
            me.team = msg.team || null;
            me.name = msg.name || null;
        
        // Add to team
        if (me.team && (me.team === "A" || me.team === "B") && me.name) {
          // Remove from old team if exists
          if (teams.A) teams.A = teams.A.filter(m => m.id !== me.id);
          if (teams.B) teams.B = teams.B.filter(m => m.id !== me.id);
          
          // Add to new team
          teams[me.team].push({ id: me.id, name: me.name, socketId: socket.id });
          ensurePlayerScore(me.team, me.name);
        }
      }
      
      socket.emit("STATE", snapshot());
      broadcast("STATE", snapshot());
            return;
        }

        // Manager commands
    if (msg.type === "MANAGER_CMD") {
      console.log('Received MANAGER_CMD:', msg.cmd, 'Role:', me.role);
      if (me.role !== "manager") {
        console.log('Rejected: not a manager');
        return;
      }
      
            const cmd = msg.cmd;

            if (cmd === "ENABLE_BUZZ") {
        console.log('Enabling buzz, current state:', state.current);
                if (!state.current) {
                    state.buzzEnabled = true;
          console.log('Buzz enabled!');

          // If a team used HOLD while buzz was disabled, arm it now and start the 10s timer.
          const now = Date.now();
          ['A', 'B'].forEach((t) => {
            if (state.holdArmed[t]) {
              state.holdUntil[t] = now + HOLD_SECONDS * 1000;
              state.holdArmed[t] = false;
            }
          });

          broadcast("BUZZ_ENABLED", {});
          broadcast("STATE", snapshot());
        } else {
          console.log('Cannot enable buzz: turn in progress');
                }
                return;
            }

            if (cmd === "RESET_ROUND") {
                endTurn("reset");
                return;
            }

            if (cmd === "MARK_CORRECT") {
                if (state.current) {
                    const t = state.current.team;
          if (t === "A" || t === "B") {
            state.scores[t] += 1;
            ensurePlayerScore(t, state.current.name);
            const ps = state.playerScores[t][playerKey(state.current.name)];
            if (ps) ps.correct += 1;
          }
                    endTurn("correct");
                }
                return;
            }

            if (cmd === "MARK_WRONG") {
                if (state.current) endTurn("wrong");
                return;
            }

            if (cmd === "SET_SCORE") {
                const { team, value } = msg;
                if ((team === "A" || team === "B") && Number.isFinite(value)) {
                    state.scores[team] = Math.max(0, Math.floor(value));
          broadcast("STATE", snapshot());
        }
        return;
      }

      if (cmd === "SET_TIMER") {
        const { duration } = msg;
        if (Number.isFinite(duration) && duration > 0 && duration <= 300) {
          state.timerDuration = Math.floor(duration);
          broadcast("STATE", snapshot());
                }
                return;
            }

      if (cmd === "SET_TEAM_NAME") {
        const { team, name } = msg;
        if (team !== "A" && team !== "B") return;
        const trimmed = String(name ?? "").trim().slice(0, 40);
        if (!trimmed) return;
        state.teamNames[team] = trimmed;
        broadcast("STATE", snapshot());
        return;
      }

      if (cmd === "SET_STEAL_POOL") {
        const { team, pool } = msg;
        if (team !== "A" && team !== "B") return;
        const p = Math.max(0, Math.min(MAX_STEAL_POOL, Math.floor(Number(pool))));
        if (!Number.isFinite(p)) return;
        state.stealsBudget[team] = p;
        state.stealsRemaining[team] = p;
        broadcast("STATE", snapshot());
        return;
      }

      if (cmd === "SET_HOLD_POOL") {
        const { team, pool } = msg;
        if (team !== "A" && team !== "B") return;
        const p = Math.max(0, Math.min(MAX_HOLD_POOL, Math.floor(Number(pool))));
        if (!Number.isFinite(p)) return;
        state.holdBudget[team] = p;
        state.holdRemainingUses[team] = p;
        // Reset hold flags for the whole team; hold will be armed again only if manager/player presses HOLD.
        state.holdUntil[team] = 0;
        state.holdArmed[team] = false;
        broadcast("STATE", snapshot());
        return;
      }

      if (cmd === "ADJUST_PLAYER_SCORE") {
        const { team, name, delta } = msg;
        if (team !== "A" && team !== "B") return;
        const trimmed = String(name ?? "").trim();
        if (!trimmed) return;
        if (!Number.isFinite(delta)) return;
        const d = Math.trunc(delta);
        if (d === 0) return;

        const ps = ensurePlayerScore(team, trimmed);
        if (!ps) return;

        // Clamp so neither player nor team score goes below zero.
        const maxNegative = -Math.min(ps.correct, state.scores[team]);
        const appliedDelta = d < 0 ? Math.max(d, maxNegative) : d;
        if (appliedDelta === 0) return;

        ps.correct += appliedDelta;
        state.scores[team] = Math.max(0, state.scores[team] + appliedDelta);
        broadcast("STATE", snapshot());
        return;
      }

      if (cmd === "RESET_ALL_SETTINGS") {
        resetAllSettingsAndScores();
        return;
      }

            return;
        }

        // Player buzz
        if (msg.type === "BUZZ" && me.role === "player") {
            if (!state.buzzEnabled) return;
            if (state.current) return; // already someone got it

            const team = me.team;
            const name = me.name;

            if (!team || !name) return;
            if (team !== "A" && team !== "B") return;

            // Hold blocks the team from answering for HOLD_SECONDS.
            if (state.holdUntil[team] && Date.now() < state.holdUntil[team]) return;

            startTurn({ team, name, responderId: me.id });
            return;
        }

        // Hold: trailing team prevents the other team from answering (10s)
        if (msg.type === "HOLD" && me.role === "player") {
            if (state.current) return; // only when waiting for buzz

            const team = me.team;
            if (!team || (team !== "A" && team !== "B")) return;

            const otherTeam = team === "A" ? "B" : "A";

            // Only allowed for the trailing team (behind with fewer points)
            if (state.scores[team] >= state.scores[otherTeam]) return;

            // Must have holds remaining
            if (state.holdRemainingUses[team] <= 0) return;

            const now = Date.now();

            // Team cannot HOLD if it is already being held (armed or active).
            if (state.holdArmed[team]) return;
            if (state.holdUntil[team] && now < state.holdUntil[team]) return;

            // Opponent cannot be already held (armed or active).
            if (state.holdArmed[otherTeam]) return;
            if (state.holdUntil[otherTeam] && now < state.holdUntil[otherTeam]) return;

            state.holdRemainingUses[team] -= 1;

            // If buzz is already enabled, start the 10s lock immediately.
            // Otherwise, arm it and start when ENABLE_BUZZ happens.
            if (state.buzzEnabled) {
              state.holdUntil[otherTeam] = now + HOLD_SECONDS * 1000;
            } else {
              state.holdArmed[otherTeam] = true;
              state.holdUntil[otherTeam] = 0;
            }

            broadcast("HOLD_USED", {
              byTeam: team,
              blockedTeam: otherTeam,
              byName: me.name,
              duration: HOLD_SECONDS,
            });
            broadcast("STATE", snapshot());
            return;
        }

        // Opposing player takes the active buzz (wrong team buzzed first)
        if (msg.type === "CLAIM_BUZZ" && me.role === "player") {
            if (!state.current) return;

            const team = me.team;
            const name = me.name;
            if (!team || !name) return;
            if (team !== "A" && team !== "B") return;
            // Only the other side can claim; not your own team's buzz
            if (state.current.team === team) return;

            // Hold blocks the team from answering (including claiming) until timer ends
            if (state.holdUntil[team] && Date.now() < state.holdUntil[team]) return;

            if (state.stealsRemaining[team] <= 0) return;

            state.stealsRemaining[team] -= 1;

            broadcast("STEAL_USED", {
              team,
              name,
              stealsLeft: state.stealsRemaining[team],
            });
            startTurn({ team, name, responderId: me.id, answerSeconds: CLAIM_BUZZ_ANSWER_SECONDS });
            return;
        }
    });
});

server.listen(PORT, () => {
  console.log(`✅ WebSocket server running on http://localhost:${PORT}`);
  console.log(`✅ Socket.io ready for connections`);
});
