require("dotenv").config();
const express = require("express");
const cors = require("cors");
const { WebSocket } = require("ws");
const path = require("path");

const app = express();
const PORT = 5001;

app.use(cors());
app.use(express.static(path.join(__dirname, "public")));
app.use(express.json());

let ws, authorized = false, tradeIndex = 0;
let openContracts = {}, totalProfit = 0, totalStake = 0, totalTrades = 0;
let stopped = true, isTrading = false, tradingInterval = null;
let settings = {};
let clients = [];
let patternSwitch = 0; // 🧩 Alternate pattern each start

// =============== EVENT STREAM ===============
app.get("/logs", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders();
  clients.push(res);
  req.on("close", () => clients = clients.filter(c => c !== res));
});

function sendLog(msg) {
  console.log(msg);
  clients.forEach(c => c.write(`data: ${msg}\n\n`));
}

function send(data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

// ================= START =================
function startTrading() {
  const { app_id, api_token } = settings;
  ws = new WebSocket(`wss://ws.derivws.com/websockets/v3?app_id=${app_id}`);

  ws.on("open", () => {
    sendLog("✅ Connected to Deriv WebSocket");
    send({ authorize: api_token });
  });

  ws.on("message", (msg) => {
    const data = JSON.parse(msg);
    if (data.error) {
      const errorMsg = data.error.message;
      sendLog("⚠️ Error: " + errorMsg);
      if (errorMsg.includes("process your trade")) {
        sendLog("🔁 Retrying trade...");
        isTrading = false;
        return;
      }
      stopBot(true);
      return;
    }

    switch (data.msg_type) {
      case "authorize":
        authorized = true;
        sendLog(`🔐 Authorized as ${data.authorize.loginid}`);
        beginTradingLoop();
        break;

      case "proposal":
        if (data.proposal?.id)
          send({ buy: data.proposal.id, price: data.proposal.ask_price });
        break;

      case "buy":
        if (data.buy?.contract_id) {
          const id = data.buy.contract_id;
          const contractType =
            settings.TRADE_PATTERN[
              (tradeIndex - 1 + settings.TRADE_PATTERN.length) %
              settings.TRADE_PATTERN.length
            ];

          openContracts[id] = { type: contractType };
          totalStake += Number(settings.stake);
          totalTrades++;

          sendLog(`💰 Trade Executed: ${contractType}`);
          sendLog(`💵 Total Stake: ${totalStake.toFixed(2)} / ${settings.max_total_stake}`);

          if (totalStake >= settings.max_total_stake && !stopped) {
            stopped = true;
            sendLog("⏳ Max total stake reached. Waiting for open contracts to close...");
          }

          send({ proposal_open_contract: 1, contract_id: id });
        }
        break;

      case "proposal_open_contract":
        if (data.proposal_open_contract?.is_sold) {
          const c = data.proposal_open_contract;
          const profit = parseFloat(c.profit);
          if (openContracts[c.contract_id]) {
            totalProfit += profit;
            const result = profit >= 0 ? "✅ PROFIT" : "❌ LOSS";
            sendLog(`🎯 ${openContracts[c.contract_id].type} → ${result} (${profit.toFixed(2)} USD)`);
            delete openContracts[c.contract_id];

            if (stopped && Object.keys(openContracts).length === 0) {
              sendLog("✅ All contracts closed. Auto-stopping bot...");
              stopBot(true);
            }
          }
        }
        break;
    }
  });

  ws.on("close", () => sendLog("🔌 WebSocket closed."));
  ws.on("error", (err) => sendLog("⚠️ " + err.message));
}

// ================= LOOP =================
function beginTradingLoop() {
  sendLog("🚀 Starting DIGIT UNDER/OVER trades...");
  tradingInterval = setInterval(() => {
    if (!authorized || stopped || isTrading || totalStake >= settings.max_total_stake) return;

    isTrading = true;
    const contractType =
      settings.TRADE_PATTERN[tradeIndex % settings.TRADE_PATTERN.length];
    const barrier = String(settings.prediction);

    sendLog(`🎯 Next Trade → ${contractType} (Barrier: ${barrier})`);

    send({
      proposal: 1,
      amount: Number(settings.stake),
      basis: "stake",
      contract_type: contractType,
      currency: "USD",
      duration: Number(settings.duration),
      duration_unit: "t",
      symbol: settings.symbol,
      barrier,
    });

    tradeIndex++;
    setTimeout(() => (isTrading = false), settings.trade_interval);
  }, settings.trade_interval);
}

// ================= STOP =================
function stopBot(closeSocket = false) {
  stopped = true;
  clearInterval(tradingInterval);

  if (closeSocket && ws && ws.readyState === WebSocket.OPEN) {
    ws.close();
  }

  sendLog("───────────────────────────────");
  sendLog("🛑 Bot stopped automatically.");
  sendLog(`📊 Total Trades: ${totalTrades}`);
  sendLog(`💵 Total Stake: $${totalStake.toFixed(2)}`);
  sendLog(`💰 Total Profit: $${totalProfit.toFixed(2)}`);
  sendLog("───────────────────────────────");
}

// ================= ROUTES =================
app.post("/start", (req, res) => {
  settings = req.body;
  stopped = false;
  totalProfit = 0;
  totalStake = 0;
  totalTrades = 0;
  tradeIndex = 0;
  openContracts = {};

  if (patternSwitch === 0) {
    settings.TRADE_PATTERN = ["DIGITUNDER", ...Array(59).fill("DIGITOVER")];
    patternSwitch = 1;
    sendLog("🔁 Using Pattern 1 (UNDER → OVERs)");
  } else {
    settings.TRADE_PATTERN = ["DIGITOVER", ...Array(59).fill("DIGITUNDER")];
    patternSwitch = 0;
    sendLog("🔁 Using Pattern 2 (OVER → UNDERs)");
  }

  startTrading();
  res.send("✅ Bot started!");
});

app.get("/stop", (req, res) => {
  stopBot(true);
  res.send("🛑 Bot stopped manually!");
});

// ================= START SERVER =================
app.listen(PORT, () =>
  console.log(`🌍 Server running → http://localhost:${PORT}`)
);
