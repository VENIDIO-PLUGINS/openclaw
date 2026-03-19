import asyncio
import json
import logging
import zmq
import websockets
import os
from datetime import datetime

# ==========================================
# OzClaw Layer 1: High-Speed Market Ingestor
# ==========================================
# This module connects to Polygon.io via WebSocket,
# maintains a local in-memory state (Zero Latency),
# and broadcasts tick data via ZeroMQ (IPC) to the Brain/Execution layers.

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class MarketStreamer:
    def __init__(self, tickers):
        self.tickers = tickers
        # Load API keys for Failover (Hot-swap)
        self.api_keys = os.getenv("POLYGON_API_KEYS", "DEMO_KEY_1,DEMO_KEY_2").split(',')
        self.current_key_index = 0
        
        # Local In-Memory Orderbook (Zero Latency Access)
        self.local_cache = {ticker: {"bid": 0, "ask": 0, "timestamp": None} for ticker in tickers}
        
        # ZeroMQ Setup for ultra-fast Inter-Process Communication (IPC)
        self.context = zmq.Context()
        self.publisher = self.context.socket(zmq.PUB)
        self.publisher.bind("tcp://127.0.0.1:5555") # Publishing port for Brain/Execution
        
    def get_current_api_key(self):
        return self.api_keys[self.current_key_index]
        
    def rotate_api_key(self):
        """Tier 2 Safety: API Key Hot-Swap on Rate Limit / Auth Error"""
        self.current_key_index = (self.current_key_index + 1) % len(self.api_keys)
        logging.warning(f"Rotating API Key to index {self.current_key_index}")

    async def stream(self):
        uri = "wss://delayed.polygon.io/stocks"
        
        while True:
            try:
                logging.info(f"Connecting to Polygon WebSocket with Key Index: {self.current_key_index}...")
                async with websockets.connect(uri) as websocket:
                    # 1. Authenticate
                    auth_message = {"action": "auth", "params": self.get_current_api_key()}
                    await websocket.send(json.dumps(auth_message))
                    auth_response = await websocket.recv()
                    logging.info(f"Auth Response: {auth_response}")
                    
                    if "status" in auth_response and "auth_failed" in auth_response:
                        logging.error("Authentication failed! Rotating key and reconnecting...")
                        self.rotate_api_key()
                        await asyncio.sleep(1)
                        continue

                    # 2. Subscribe to Tickers (Quotes for Arbitrage)
                    sub_message = {"action": "subscribe", "params": ",".join([f"Q.{t}" for t in self.tickers])}
                    await websocket.send(json.dumps(sub_message))
                    
                    # 3. Listen and Broadcast (The Hot Loop)
                    async for message in websocket:
                        data = json.loads(message)
                        for item in data:
                            if item.get("ev") == "Q": # Quote Event
                                ticker = item.get("sym")
                                bid = item.get("bp")
                                ask = item.get("ap")
                                
                                # Update Local Memory (Zero Latency)
                                self.local_cache[ticker]["bid"] = bid
                                self.local_cache[ticker]["ask"] = ask
                                self.local_cache[ticker]["timestamp"] = datetime.now().isoformat()
                                
                                # Broadcast via ZeroMQ to Layer 2 (Brain & Execution)
                                zmq_msg = f"TICK {ticker} {bid} {ask}"
                                self.publisher.send_string(zmq_msg)

            except websockets.ConnectionClosed as e:
                logging.warning(f"WebSocket closed: {e}. Reconnecting in 1 second...")
                await asyncio.sleep(1)
            except Exception as e:
                logging.error(f"Unexpected error in stream: {e}")
                self.rotate_api_key()
                await asyncio.sleep(1)

if __name__ == "__main__":
    TARGET_TICKERS = ["AAPL", "MSFT", "TSLA"]
    streamer = MarketStreamer(TARGET_TICKERS)
    
    try:
        logging.info("Starting OzClaw Market Ingestor...")
        asyncio.run(streamer.stream())
    except KeyboardInterrupt:
        logging.info("Shutting down gracefully...")
