import os
from dotenv import load_dotenv

load_dotenv()

# Polymarket (REQUIRED)
POLY_PRIVATE_KEY = os.getenv("POLY_PRIVATE_KEY")
POLY_API_KEY = os.getenv("POLY_API_KEY")
POLY_API_SECRET = os.getenv("POLY_API_SECRET")

# Validate required keys
if not all([POLY_PRIVATE_KEY, POLY_API_KEY, POLY_API_SECRET]):
    raise ValueError("❌ Missing required Polymarket credentials in .env")

# Binance (OPTIONAL - not used for public data)
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY")  # May be None
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET")  # May be None

# Infrastructure
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
