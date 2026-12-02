# Geo Race

A geography quiz game: find the highlighted country on the map or name the flag before your clock runs out.

- **Solo**: practice runs with challenge links, plus two daily challenges (map and flags), one try each per day.
- **Two teams**: chess-clock duel with full end-of-game stats and saved team history.

## How it's hosted

- `index.html`: the whole game (no build step).
- `api/geo.js`: a Vercel function that stores shared scoreboards in Upstash Redis.
  It reads `KV_REST_API_URL` / `KV_REST_API_TOKEN` (or `UPSTASH_REDIS_REST_URL` / `UPSTASH_REDIS_REST_TOKEN`),
  which Vercel adds when an Upstash for Redis database is connected under the project's **Storage** tab.

Check the scoreboard service at `/api/geo`: it should return `{"ok":true,...}`.

## Credits

Flag artwork from [country-flag-icons](https://github.com/catamphetamine/country-flag-icons) (MIT licence), built into `index.html`.
