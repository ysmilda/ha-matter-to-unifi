# Matter to UniFi

Every 10 minutes, each Matter device in Home Assistant that UniFi Network does
not have yet is shared with it, one at a time. Battery devices are included. Names are copied too.

## Setup

1. In UniFi Network, create an API key for the local console. Its admin must
   be allowed to change Network settings.
2. Fill in `unifi_host` (the console's IP address) and `unifi_token` (the key).
3. Start the app. **It starts adding devices immediately.** Follow the log.

## Good to know

- It never removes anything. Delete a device from UniFi only, and it is added
  again.
- A device that fails is retried after 1 hour, then 2, 4 and so on, up to once
  a day. Restart the app to retry everything now.
- Offline devices are skipped until they are back.
- Names get their area in front, like "Office Lamp", unless they already start
  with it.
- Home Assistant decides the names: a name changed in UniFi is changed back. A
  new device gets its name on the next round, about 10 minutes later.
- Only UniFi's `default` site is supported.
- If the app stops with HTTP 401 or 403, check the token and what its admin may
  do. With HTTP 404, this version of UniFi Network has no such Matter API.
- It uses UniFi's private Matter API, which an update can change.
- The console's certificate is not checked, as it is normally self-signed.
