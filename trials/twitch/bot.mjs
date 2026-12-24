// An ordinary bot on Twurple: nothing here knows Lenticel.
//
// Answers "trial <n>" with a message, and fulfills each redemption of a reward.
import { ApiClient } from '@twurple/api';
import { StaticAuthProvider } from '@twurple/auth';
import { EventSubWsListener } from '@twurple/eventsub-ws';

const CHANNEL = '42';
// Lenticel puts the real token in.
const apiClient = new ApiClient({ authProvider: new StaticAuthProvider('app', 'placeholder') });
const listener = new EventSubWsListener({ apiClient });

listener.onChannelChatMessage(CHANNEL, CHANNEL, async ({ messageText }) => {
  const [, number] = messageText.match(/^trial (\d+)$/) ?? [];
  if (!number) return;
  const text = `answer ${number} (${Math.random().toString(36).slice(2, 8)})`;
  await apiClient.chat.sendChatMessage(CHANNEL, text);
});
listener.onChannelRedemptionAdd(CHANNEL, ({ id, rewardId }) => (
  apiClient.channelPoints.updateRedemptionStatusByIds(CHANNEL, rewardId, [id], 'FULFILLED')
));

let missing = 2;
listener.onSubscriptionCreateSuccess(() => {
  missing -= 1;
  if (missing === 0) console.log('bot: ready');
});
listener.onSubscriptionCreateFailure((_, error) => console.log(`bot: ${error}`));
listener.start();
