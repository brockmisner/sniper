#!/usr/bin/env python3
"""
PolyBot: Binance → Polymarket Arbitrage Engine
Production Version v1.0
"""

import asyncio
import aiohttp
import websockets
import json
import time
import logging
import os
import sys
from datetime import datetime
from typing import Optional, Dict, Any
from dataclasses import dataclass, field
from collections import deque
import numpy as np
from scipy.stats import norm

# Local imports
from config import *
from latency import LatencyCollector, ExecutionLatencyMetrics
from signing import PolySigner

# =============================================================================
# LOGGING SETUP
# =============================================================================

os.makedirs('logs', exist_ok=True)
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s.%(msecs)03d - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(f'logs/bot_{datetime.now().strftime("%Y%m%d")}.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# =============================================================================
# GLOBAL STATE
# =============================================================================

@dataclass
class MarketState:
    """Holds real-time market data"""
    btc_price: Optional[float] = None
    open_price: Optional[float] = None
    expiry_ts: Optional[float] = None
    up_bid: Optional[float] = None
    up_ask: Optional[float] = None
    down_bid: Optional[float] = None
    down_ask: Optional[float] = None
    sigma_1m: float = 65.42  # Calibrated volatility
    condition_id: str = ""
    up_token_id: str = ""
    down_token_id: str = ""

@dataclass
class PersistState:
    """Persistence logic state"""
    side: Optional[str] = None
    start_ms: Optional[int] = None

class LagAdaptiveZ:
    """Dynamic Z-gate based on API latency"""
    def __init__(self, window=500):
        self.lags = deque(maxlen=window)
        self.Z_BASE = 0.70
        self.LAG_REF = 700.0
        self.K = 0.0005
        self.Z_MIN_LO = 0.55
        self.Z_MIN_HI = 1.00

    def add_lag(self, lag_ms: float):
        if lag_ms and lag_ms > 0:
            self.lags.append(float(lag_ms))

    def current_z(self) -> float:
        if len(self.lags) < 50:
            return self.Z_BASE
        p50 = float(np.percentile(self.lags, 50))
        z = self.Z_BASE + self.K * (self.LAG_REF - p50)
        return float(max(self.Z_MIN_LO, min(self.Z_MIN_HI, z)))

# =============================================================================
# DECISION ENGINE
# =============================================================================

def ms_now() -> int:
    return int(time.time() * 1000)

def fee_per_share_roundtrip(price: float, fee_rate: float = FEE_RATE_PEAK) -> float:
    return fee_rate * (price + 1.0)

def cone_p_and_z(btc_price: float, open_price: float, sec_remaining: float, sigma_1m: float):
    tau_min = max(0.01, sec_remaining / 60.0)
    vol = sigma_1m * np.sqrt(tau_min)
    if vol <= 0:
        p = 1.0 if btc_price > open_price else 0.0
        z = np.inf if btc_price > open_price else -np.inf
        return p, z
    z = np.log(btc_price / open_price) / vol
    p = float(norm.cdf(z))
    return p, float(z)

def decide_edge(
    *,
    btc_price: float,
    open_price: float,
    sec_remaining: float,
    sigma_1m: float,
    up_bid: float, up_ask: float,
    down_bid: float, down_ask: float,
    lag_adaptive: LagAdaptiveZ,
    persist: PersistState,
):
    debug = {}
    
    # 1) Time window check
    if not (WINDOW_LO <= sec_remaining <= WINDOW_HI):
        persist.side = None
        persist.start_ms = None
        return None, None, None, 0.0, {"reason": "time_window"}

    # 2) Sanity filters
    spread_up = abs(up_ask - up_bid)
    spread_dn = abs(down_ask - down_bid)
    spread_max = max(spread_up, spread_dn)
    parity = up_ask + down_ask
    debug.update({"spread_max": spread_max, "parity": parity})

    if spread_max > SPREAD_MAX or not (PARITY_LO <= parity <= PARITY_HI):
        persist.side = None
        persist.start_ms = None
        return None, None, None, 0.0, {"reason": "filters"}

    # 3) Cone probability
    p, z = cone_p_and_z(btc_price, open_price, sec_remaining, sigma_1m)
    debug.update({"p_cone": p, "z": z})

    # 4) Execution edges
    edge_up = p - up_ask - fee_per_share_roundtrip(up_ask)
    edge_dn = (1.0 - p) - down_ask - fee_per_share_roundtrip(down_ask)

    if edge_up >= edge_dn:
        side, ask, bid, edge = "UP", up_ask, up_bid, float(edge_up)
    else:
        side, ask, bid, edge = "DOWN", down_ask, down_bid, float(edge_dn)
    
    debug.update({"side": side, "ask": ask, "edge": edge})

    # 5) Dynamic Z gate
    Z_MIN = lag_adaptive.current_z()
    debug["Z_MIN"] = Z_MIN
    if (side == "UP" and z < Z_MIN) or (side == "DOWN" and z > -Z_MIN):
        persist.side = None
        persist.start_ms = None
        return None, None, None, 0.0, {"reason": "z_gate"}

    # 6) Edge floor
    if edge < EDGE_BASE:
        persist.side = None
        persist.start_ms = None
        return None, None, None, 0.0, {"reason": "edge_floor"}

    # 7) Ask cap ladder
    cap = 0.0
    if edge >= 0.12: cap = 0.80
    elif edge >= 0.08: cap = 0.75
    elif edge >= 0.05: cap = 0.70
    
    if cap <= 0 or ask > cap:
        persist.side = None
        persist.start_ms = None
        return None, None, None, 0.0, {"reason": "cap"}

    # 8) Persistence wait
    wait_s = 0.05 if edge >= 0.12 else (0.15 if edge >= 0.08 else (0.35 if edge >= 0.05 else 0.70))
    now = ms_now()
    if persist.side != side:
        persist.side = side
        persist.start_ms = now
    if (now - persist.start_ms) < int(wait_s * 1000):
        return None, None, None, 0.0, {"reason": "waiting"}

    # 9) Build order
    limit_price = min(ask + TICK_BUFFER, cap)
    token = "UP_TOKEN" if side == "UP" else "DOWN_TOKEN"
    return side, token, float(limit_price), float(SIZE_SHARES), {"reason": "FIRE", **debug}

# =============================================================================
# MAIN BOT CLASS
# =============================================================================

class PolyBot:
    def __init__(self):
        self.state = MarketState()
        self.lag_tracker = LagAdaptiveZ()
        self.persist = PersistState()
        self.latency_collector = LatencyCollector()
        self.signer = PolySigner()
        self.session: Optional[aiohttp.ClientSession] = None
        self.running = True
        self.last_binance_msg = 0
        self.last_poly_msg = 0

    async def init_session(self):
        connector = aiohttp.TCPConnector(
            limit=10, ttl_dns_cache=300, use_dns_cache=True, enable_cleanup_closed=True
        )
        self.session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=5))

    async def close_session(self):
        if self.session:
            await self.session.close()

    async def fetch_market_metadata(self):
        """Fetch condition info from Polymarket REST"""
        url = f"https://clob.polymarket.com/conditions/{self.state.condition_id}"
        try:
            async with self.session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    self.state.open_price = float(data.get("strike_price", 0))
                    self.state.expiry_ts = float(data.get("expiration", 0))
                    # Note: You may need to map yes_token/no_token to asset_ids separately
                    logger.info(f"✅ Market loaded: Open={self.state.open_price}, Expiry={self.state.expiry_ts}")
                else:
                    logger.error(f"❌ Failed to fetch metadata: {resp.status}")
        except Exception as e:
            logger.error(f"❌ Metadata error: {e}")

    async def binance_ws(self):
        """Public WebSocket for BTC Price"""
        uri = "wss://stream.binance.com:9443/ws/btcusdt@ticker"
        while self.running:
            try:
                async with websockets.connect(uri, ping_interval=20) as ws:
                    logger.info("✅ Connected to Binance WS")
                    while self.running:
                        msg = json.loads(await ws.recv())
                        self.last_binance_msg = ms_now()
                        self.state.btc_price = float(msg["c"])
                        # Record latency for adaptive Z
                        lag = self.last_binance_msg - float(msg["E"])
                        self.lag_tracker.add_lag(lag)
                        await self.evaluate_signal()
            except Exception as e:
                logger.error(f"❌ Binance WS error: {e}")
                await asyncio.sleep(5)

    async def polymarket_ws(self):
        """Polymarket CLOB WebSocket for Token Prices"""
        uri = "wss://clob.polymarket.com"
        while self.running:
            try:
                async with websockets.connect(uri, ping_interval=20) as ws:
                    # Subscribe
                    sub_payload = {
                        "type": "market",
                        "assets_ids": [self.state.up_token_id, self.state.down_token_id],
                        "custom_feature_enabled": True
                    }
                    await ws.send(json.dumps(sub_payload))
                    logger.info("✅ Connected to Polymarket WS")
                    
                    # Heartbeat task
                    heartbeat = asyncio.create_task(self._heartbeat(ws))
                    
                    while self.running:
                        msg = json.loads(await ws.recv())
                        self.last_poly_msg = ms_now()
                        if msg.get("event_type") == "best_bid_ask":
                            asset_id = msg["asset_id"]
                            if asset_id == self.state.up_token_id:
                                self.state.up_bid = float(msg["best_bid"])
                                self.state.up_ask = float(msg["best_ask"])
                            elif asset_id == self.state.down_token_id:
                                self.state.down_bid = float(msg["best_bid"])
                                self.state.down_ask = float(msg["best_ask"])
                            await self.evaluate_signal()
                    
                    heartbeat.cancel()
            except Exception as e:
                logger.error(f"❌ Polymarket WS error: {e}")
                await asyncio.sleep(5)

    async def _heartbeat(self, ws):
        while self.running:
            await asyncio.sleep(10)
            try:
                await ws.send(json.dumps({"type": "ping"}))
            except: pass

    async def evaluate_signal(self):
        """Run decision engine"""
        if None in [self.state.btc_price, self.state.open_price, self.state.expiry_ts, 
                    self.state.up_ask, self.state.down_ask]:
            return
        
        sec_remaining = max(0, self.state.expiry_ts - time.time())
        side, token, limit_price, size, debug = decide_edge(
            btc_price=self.state.btc_price,
            open_price=self.state.open_price,
            sec_remaining=sec_remaining,
            sigma_1m=self.state.sigma_1m,
            up_bid=self.state.up_bid, up_ask=self.state.up_ask,
            down_bid=self.state.down_bid, down_ask=self.state.down_ask,
            lag_adaptive=self.lag_tracker,
            persist=self.persist,
        )
        
        if side and debug.get("reason") == "FIRE":
            logger.info(f"🎯 SIGNAL: {side} @ {limit_price:.3f} | Edge={debug['edge']:+.2%} | Z={debug['z']:.2f}")
            await self.place_order(side, token, limit_price, size, debug)

    async def place_order(self, side: str, token: str, limit_price: float, size: float, debug: dict):
        """Sign and submit order to Polymarket CLOB"""
        metrics = ExecutionLatencyMetrics()
        metrics.t1_signal_generated = ms_now()
        
        try:
            # Sign
            metrics.t2_order_signed = ms_now()
            signed_order = await self.signer.sign_and_prepare(side, limit_price, size)
            
            # Submit
            metrics.t3_order_submitted = ms_now()
            async with self.session.post(
                "https://clob.polymarket.com/order",
                json=signed_order,
                headers=self.signer.get_auth_headers()
            ) as resp:
                metrics.t4_ack_received = ms_now()
                if resp.status == 200:
                    self.latency_collector.record(metrics)
                    logger.info(f"✅ ORDER FILLED: {side} | Latency={metrics.total_execution_latency}ms")
                else:
                    logger.error(f"❌ Order failed: {resp.status} - {await resp.text()}")
        except Exception as e:
            logger.error(f"❌ Order exception: {e}")

    async def run(self):
        await self.init_session()
        await self.fetch_market_metadata()
        
        # Start WS tasks
        tasks = [
            asyncio.create_task(self.binance_ws()),
            asyncio.create_task(self.polymarket_ws())
        ]
        
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            logger.info("⛔ Stopped by user")
        finally:
            self.running = False
            await self.close_session()

# =============================================================================
# ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    bot = PolyBot()
    asyncio.run(bot.run())
