// Lets a user allow the test app what the trial needs. The file of the credentials has to have the
// app's id and its secret already, and gets a refresh token. Nothing secret is printed.
import { chmodSync, readFileSync, writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { CREDENTIALS, token } from './real.mjs';

const SCOPES = 'user:read:chat user:write:chat channel:manage:broadcast';

const [client_id, client_secret] = readFileSync(CREDENTIALS, 'utf8').trim().split(/\s+/);
const asked = await token({ client_id, scopes: SCOPES }, 'device');
if (!asked.device_code) throw new Error(`Twitch says ${asked.message}`);
console.log(`Open ${asked.verification_uri} and allow the app, within ${Math.round(asked.expires_in / 60)} minutes.`);
const end = Date.now() + asked.expires_in * 1000;
for (;;) {
  await sleep(asked.interval * 1000);
  const answer = await token({
    client_id, client_secret, scopes: SCOPES, device_code: asked.device_code,
    grant_type: 'urn:ietf:params:oauth:grant-type:device_code',
  });
  if (answer.refresh_token) {
    writeFileSync(CREDENTIALS, `${client_id}\n${client_secret}\n${answer.refresh_token}\n`);
    chmodSync(CREDENTIALS, 0o600);
    console.log(`Saved to ${CREDENTIALS}.`);
    break;
  }
  if (answer.message !== 'authorization_pending' || Date.now() > end) throw new Error(`Twitch says ${answer.message}`);
}
