import os
from dotenv import load_dotenv

# This loads the variables from .env into the standard os.environ dictionary
load_dotenv(override=True)
config = {
        # User-specific properties that you must set
        'bootstrap.servers': os.getenv("bootstrap.servers"),
        'sasl.username':     os.getenv("sasl.username"),
        'sasl.password':     os.getenv("sasl.password"),

        # Fixed properties
        'security.protocol': 'SASL_SSL',
        'sasl.mechanisms':   'PLAIN',
        'acks':              'all'
    }
KAFKA_TOPIC = "web_bronze_raw"

# Extract variables safely
base_url = os.getenv("BASE_URL")
api_key = os.getenv("API_KEY")
FIRECRAWL_API_KEY = os.getenv("FIRECRAWL_API_KEY")
TAVILY_API_KEY = os.getenv("TAVILY_API_KEY")


