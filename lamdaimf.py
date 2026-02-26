import requests
import json

# Working IMF API example — gets US CPI data
url = "https://api.imf.org/external/sdmx/3.0/data/IFS/Q.USA.PCPI_IX.?startPeriod=2010&endPeriod=2024"

response = requests.get(url)

if response.status_code == 200:
    data = response.json()
    with open("imf_data.json", "w") as f:
        json.dump(data, f, indent=4)
    print("✅ Data saved successfully to imf_data.json")
else:
    print(f"❌ Error: {response.status_code}")
    print(response.text)
