# LW Era — 24/7 Autonomous GMB Outreach Engine

Autonomous cold outreach engine powered by GitHub Actions.

### Daily Schedules (IST):
- 🇦🇺 **GMB_Australia**: 05:00 AM IST
- 🇸🇬 **GMB_Singapore**: 07:30 AM IST
- 🇦🇪 **GMB_UAE**: 11:30 AM IST
- 🇨🇭 **GMB_Switzerland**: 01:30 PM IST
- 🇬🇧 **GMB_UK**: 03:00 PM IST
- 🇺🇸 **GMB_USA**: 08:00 PM IST
- 🇨🇦 **GMB_Canada**: 08:30 PM IST

### Architecture:
- Runs in the cloud via GitHub Actions on exact cron schedules.
- Zero local PC dependencies (runs 24/7 even when your PC is offline).
- Credentials encrypted via GitHub Repository Secrets.
- Rate-limited to safe 1-minute intervals.
- Live synchronization with Google Sheet.
