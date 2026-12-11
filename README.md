# PULSE: global health radar

**A live map of what threatens human health right now: outbreaks, early pandemic signals, strained hospitals, medicine shortages, disasters, heat and air pollution. Plus 34,000 live public cameras, flights, ships and satellites. All from free, public data.**

![PULSE demo: live counts, live camera walls in the USA, Norway and London, flights over the Strait of Hormuz, Nipah early warning, hospital strain, Area 51](docs/demo.gif)

🎬 [Watch the sharper video (MP4)](docs/demo.mp4)

**[▶ Open the live map: pulse-jq5g.onrender.com](https://pulse-jq5g.onrender.com)** · no install, no sign-up (free hosting: if nobody has visited for a while, give it ~1 minute to wake up)

---

## What it does

| | |
|---|---|
| 📡 **Pandemic early warning** | Spikes in Wikipedia searches and news for ~30 dangerous diseases, plus "mystery illness" reports in English, French, Spanish and Portuguese. These signals often move before official reports. |
| 🦠 **Outbreaks** | WHO Disease Outbreak News, CDC, ECDC, Africa CDC and Nigeria CDC on one map. |
| ⚠ **Threat Index** | A 0–100 score per country combining outbreaks, disasters, heat, air, fires and a 7-day disease-weather outlook. Printable daily brief. |
| 🏥 **Hospital strain** | What each country's hospitals face now against their beds, doctors, nurses and spending. |
| ✈ **Import risk** | Which outbreaks could travel, by air route and live flights. |
| 💊 **Medicine supply** | US and EU shortages, FDA recalls, UK alerts and WHO falsified-medicine alerts. |
| 🌍 **Environment** | Air quality, heat, NASA fire detections, earthquakes, GDACS disasters and rain radar. |
| 📹 **Live cameras** | About 34,000 government traffic cameras in 13 countries, with live video in the US, Norway and London. |
| 🛰 **Tracking** | Live flights (OpenSky), ships (AIS), satellites (CelesTrak), with one-tap hotspots: Hormuz, Suez, Red Sea, Malacca, Panama, Area 51… |
| ✨ **HI assistant** | Ask in plain words ("Is Nipah spreading?", "Which hospitals will be overwhelmed?"). It answers from the live data and moves the map. Runs on Claude. |

Everything is labelled with its source and how fresh it is. Early-warning items are **signals to verify, not confirmed outbreaks**.

## Run it yourself (personal or non-commercial use)

```bash
git clone https://github.com/anthoniooladimeji11-coder/pulse-health-radar.git
cd pulse-health-radar
pip install -r requirements.txt
python3 server.py
```

Open http://localhost:8765. The first load gathers the feeds; give it a few seconds.

For the HI assistant, paste a [Claude API key](https://console.anthropic.com) into its panel, or run `ant auth login`, or set `ANTHROPIC_API_KEY`.

## Put it online

**Render:** the `pulse` service deploys this repo's `main` branch (`render.yaml`). In the Render dashboard, use **Manual Deploy → Deploy latest commit** after pushing.

**Anywhere with Docker:**

```bash
docker build -t pulse .
docker run -p 8765:8765 pulse
```

### Public mode (`PULSE_PUBLIC=1`, already on in Docker and Render)

| Setting | Default | What it does |
|---|---|---|
| `PULSE_SHARED_AI` | `0` | `1` lets visitors use HI on **your** `ANTHROPIC_API_KEY`, with daily limits. With `0`, visitors bring their own key. It's sent with each question to pass on to Claude and never stored. |
| `PULSE_AI_DAILY` | `5` | Free HI questions per visitor per day |
| `PULSE_AI_DAILY_TOTAL` | `200` | Free HI questions per day for the whole site |
| `PULSE_RATE` | `240` | Data requests per visitor per minute |
| `AISSTREAM_API_KEY` | none | Worldwide ships from [aisstream.io](https://aisstream.io). Without it, ships cover the Baltic only. |

All upstream feeds are cached on the server, so 10,000 visitors cost the data providers about as much as one.

## Data sources

WHO · CDC · ECDC · Africa CDC · NCDC · openFDA · EMA · MHRA · World Bank · Open-Meteo · NASA FIRMS · USGS · GDACS · RainViewer · OpenStreetMap · OpenSky Network · CelesTrak · Digitraffic · AISStream · Wikimedia pageviews · Google News · public traffic-camera feeds from US state DOTs, TfL, Statens vegvesen, Hessen Mobil and others ([Live-Environment-Streams](https://github.com/william-ricchiuti/Live-Environment-Streams)).

Each source keeps its own license and terms. Cameras are official public feeds, loaded directly from the agency.

## Not medical advice

PULSE combines public data automatically and can be wrong, late or incomplete. For decisions about health, travel or safety, check with WHO, your national public-health agency or a doctor.

## License

**Source-available, not open source:** [PolyForm Noncommercial 1.0.0](LICENSE).

- ✅ Free to read, run, change and share for **personal, research, education, charity or government** use.
- ❌ **Commercial use** (selling it, running it as a paid or ad-funded service, using it inside a business) needs a separate license. Open an issue to ask.
