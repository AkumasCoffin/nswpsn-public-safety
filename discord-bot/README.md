# AusAware Alert Discord Bot

A Discord bot that provides real-time alerts for NSW emergency services, BOM warnings, traffic incidents, power outages, and pager messages.

**Website:** [ausaware.forcequit.xyz](https://ausaware.forcequit.xyz/)

## Features

- 🔥 **RFS Incidents** - Bush fire alerts from NSW Rural Fire Service
- ⛈️ **BOM Warnings** - Weather warnings (severe weather, marine, and general)
- 🚗 **Traffic Alerts** - Incidents, roadwork, floods, fires, and major events
- ⚡ **Power Outages** - Endeavour Energy, Ausgrid and Essential Energy (NSW), AusNet, CitiPower, Powercor and Jemena (Victoria), SA Power Networks and Western Power outages
- 📟 **Pager Feed** - Real-time pager messages, filtered by capcode, incident type and/or agency

## Commands

### Setup & Configuration

| Command | Description |
|---------|-------------|
| `/setup [channel]` | Interactive setup wizard for alerts and pager |
| `/alert <channel> [type] [role]` | Set up alerts for a channel (leave type empty for ALL) |
| `/alert-remove <channel> [type]` | Remove alert subscriptions (leave type empty for ALL) |
| `/alert-list` | List all alert subscriptions for this server |
| `/pager <channel> [capcodes] [types] [agencies] [role]` | Set up pager alerts and their filters |
| `/pager-remove <channel>` | Remove pager subscription |

### Info Commands

| Command | Description |
|---------|-------------|
| `/help` | Show available commands and alert types |
| `/status` | Check bot status and statistics |

## Setup

### 1. Create a Discord Application

1. Go to [Discord Developer Portal](https://discord.com/developers/applications)
2. Click "New Application" and give it a name
3. Go to "Bot" section and click "Add Bot"
4. Copy the bot token (you'll need this later)
5. Enable "Message Content Intent" under Privileged Gateway Intents

### 2. Configure Bot Permissions

1. Go to "OAuth2" → "URL Generator"
2. Select scopes: `bot`, `applications.commands`
3. Select bot permissions:
   - Send Messages
   - Embed Links
   - Mention Everyone (for role pings)
   - Read Message History
   - Use Slash Commands
   - Manage Messages, Attach Files (the bug-report / suggestion intake channels:
     the bot removes each member's message once filed, leaving only its
     how-to, and re-sends their screenshots on the public board)
4. Copy the generated URL and use it to invite the bot to your server

### 3. Configure Environment

```bash
# Copy the example environment file
cp .env.example .env

# Edit .env with your configuration
nano .env
```

Required environment variables:
- `DISCORD_BOT_TOKEN` - Your Discord bot token
- `API_BASE_URL` - URL of the NSW PSN API (default: http://localhost:8000)
- `NSWPSN_API_KEY` - API key for authentication

### 4. Install Dependencies

```bash
# Create virtual environment (recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 5. Run the Bot

```bash
python bot.py
```

## Alert Types

<!-- BEGIN GENERATED ALERT TYPES -->

_Generated from `shared/alert-catalog.json` by `gen_readme_alert_types.py` — do not edit by hand._

| Provider | Type | Agency | Description |
|----------|------|--------|-------------|
| NSW Rural Fire Service | `rfs` | NSW RFS | RFS Major Incidents |
| NASA FIRMS | `firms` | NASA FIRMS | FIRMS Fire Hotspots |
| VIC Emergency | `cfa` | CFA (Vic) | CFA (Vic) |
| VIC Emergency | `deeca` | DEECA (Vic) | DEECA (Vic) |
| VIC Emergency | `vicses` | SES | VICSES (Vic) |
| VIC Emergency | `emv` | EMV (Vic) | EMV (Vic) |
| VIC Emergency | `esta` | Triple Zero Vic (dispatch) | Triple Zero Vic (dispatch) |
| QLD Fire Department | `qfd` | QLD Fire Dept | QFD Incidents |
| QLD Fire Department | `qfd_warning` | QLD Fire Dept | QFD Warnings |
| DFES (WA) | `dfes` | DFES (WA) | DFES Incidents |
| DFES (WA) | `dfes_warning` | DFES (WA) | DFES Warnings |
| SA Fire Services | `sa_cfs` | SA CFS | SA CFS |
| SA Fire Services | `sa_mfs` | SA MFS | SA MFS |
| TasALERT (TAS) | `tasalert` | TasALERT (TAS) | TasALERT Incidents |
| TasALERT (TAS) | `tasalert_warning` | TasALERT (TAS) | TasALERT Warnings |
| NT Emergency | `nt_fire` | NT Fire & Rescue | NT Fire & Rescue |
| NT Emergency | `nt_bushfires` | Bushfires NT | Bushfires NT |
| ACT Ambulance | `act_ambulance` | ACT Ambulance Service | ACT Ambulance |
| Bureau of Meteorology | `bom_land` | Bureau of Meteorology | BOM Land Warnings |
| Bureau of Meteorology | `bom_marine` | Bureau of Meteorology | BOM Marine Warnings |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_incident` | NSW, QLD, VIC, SA and ACT road agencies | Traffic Incidents |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_roadwork` | NSW, QLD, VIC, SA and ACT road agencies | Traffic Roadwork |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_flood` | NSW, QLD, VIC, SA and ACT road agencies | Flood Hazards |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_fire` | Transport for NSW | Traffic Fires |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_majorevent` | NSW, QLD, VIC, SA and ACT road agencies | Major Events |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_alpine` | Transport for NSW | Alpine Conditions |
| Roads (NSW, QLD, VIC, SA, ACT, TAS) | `traffic_lga` | Transport for NSW | Council Roads |
| Power outages | `endeavour_current` | Endeavour Energy | Endeavour Current Outages |
| Power outages | `endeavour_planned` | Endeavour Energy | Endeavour Planned Outages |
| Power outages | `ausgrid` | Ausgrid | Ausgrid Outages |
| Power outages | `essential_unplanned` | Essential Energy | Essential Energy Unplanned Outages |
| Power outages | `essential_future` | Essential Energy | Essential Energy Future Outages |
| Power outages | `ausnet` | AusNet | AusNet Outages |
| Power outages | `citipower` | CitiPower | CitiPower Outages |
| Power outages | `powercor` | Powercor | Powercor Outages |
| Power outages | `jemena` | Jemena | Jemena Outages |
| Power outages | `sapn` | SA Power Networks | SA Power Networks Outages |
| Power outages | `westernpower` | Western Power | Western Power Outages |
| User Submissions | `user_incident` | User Submissions | User Incidents |
| Radio Scanner | `radio_summary` | Radio Scanner | Radio Summary |
| The Wire | `wire_article` | The Wire | Wire Articles |
| The Wire | `wire_fleet` | The Wire | Wire Fleet Additions |
| Dorsal Watch | `shark_report` | Dorsal Watch | Shark Reports |

<!-- END GENERATED ALERT TYPES -->

## Pager Filters

A pager subscription can be narrowed three ways. Within a filter a message
needs to hit **any** of the values listed; across filters it has to pass
**every** filter that is set. Filters left empty don't count.

| Filter | `/pager` option | Matches on |
|--------|-----------------|------------|
| Capcode | `capcodes` | The pager address, e.g. `SNSTGEO`. Common prefixes: `SN` Shoalhaven, `SH` Southern Highlands, `IS` Illawarra South, `IW` Illawarra West |
| Incident type | `types` | The parsed incident type, e.g. `MVA`, `Bush Fire`, `AFA` (same as the map and logs). Not case-sensitive. Stop messages have the type `STOP MESSAGE` |
| Agency | `agencies` | The capcode's agency from Pagermon: `NSWRFS`, `FRNSW`, `NSWAS`, `SES`, `POLICE`, `VRA` (`RFS`, `Ambulance` and similar are accepted) |

So capcodes `SNSTGEO, SNHUSKI` with types `MVA, Bush Fire` posts an MVA or a
bush fire paged to either brigade. With no filters set, every pager message is
posted.

Options you leave out of `/pager` keep their current value; pass `none` to
clear one. The web dashboard edits the same filters under the Pager source,
where capcodes are picked from Pagermon's full capcode list (search by
capcode or name, narrow by agency, select all of an agency, or click and drag
across rows). The backend syncs that list from Pagermon's `/api/capcodes`
into `pager_capcode_aliases` about once a day (staff can force it from the
staff page: Data › Capcodes › Refresh from Pagermon), using
`PAGERMON_API_KEY`, or `PAGERMON_INGEST_API_KEY` when that is unset and the
ingest URL is the same Pagermon host.

Filters are stored on the preset: capcodes in `pager_capcodes` (compared
without leading zeros), types and agencies in `filters.pager` (`{"types":
[...], "agencies": [...]}`). Matching is in `pager_filters.py`; tests in
`test_pager_filters.py`.

## Example Usage

```
# Set up RFS alerts in #fire-alerts channel, pinging @Firefighters role
/alert #fire-alerts rfs @Firefighters

# Set up BOM weather warnings in #weather channel
/alert #weather bom

# Set up pager feed for specific brigades
/pager #pager-feed SNSTGEO,SNHUSKI @OnCall

# Set up all pager messages (no filter)
/pager #all-pager

# Only MVAs and structure fires paged to RFS or SES capcodes
/pager #pager-mva types:MVA, Structure Fire agencies:NSWRFS, SES

# Only MVAs paged to your brigades
/pager #pager-feed capcodes:SNSTGEO, SNHUSKI types:MVA

# Clear the type filter, keep the rest
/pager #pager-mva types:none
```

## Data Sources

This bot uses the AusAware API which aggregates data from:
- NSW Rural Fire Service (RFS)
- NASA FIRMS satellite hotspots
- Bureau of Meteorology (BOM)
- Live Traffic NSW
- Endeavour Energy / Ausgrid / Essential Energy
- AusNet / CitiPower / Powercor / Jemena (Victoria), SA Power Networks, Western Power
- VicEmergency (CFA/DEECA), QLD Fire Department, DFES (WA), SA CFS/MFS, NT Fire & Rescue
- The Wire (AusAware's own reporting: articles + fleet)
- User-submitted incidents & the radio scanner
- Pager feed data

## License

This project is for educational and community safety purposes.

