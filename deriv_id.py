import os
import requests
from dotenv import load_dotenv

load_dotenv(override=True)

PAT = os.getenv("DERIV_PAT")
APP_ID = os.getenv("DERIV_APP_ID")

if not PAT or not APP_ID:
    raise ValueError("Missing DERIV_PAT or DERIV_APP_ID")

headers = {
    "Authorization": f"Bearer {PAT}",
    "Deriv-App-ID": APP_ID
}

url = "https://api.derivws.com/trading/v1/options/accounts"

response = requests.get(
    url,
    headers=headers,
    timeout=20
)

print("Status:", response.status_code)
print("Response:", response.text)