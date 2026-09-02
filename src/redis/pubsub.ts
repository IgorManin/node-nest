import { redisPublisher, redisSubscriber } from "./client.ts";

export type ChatMessageEvent = {
  type: "message.created";
  message: { id: string; chatId: string; senderId: string; text: string; createdAt: string };
};

const handlers = new Map<string, (event: ChatMessageEvent) => void>();
let listenerInstalled = false;
export const chatChannel = (chatId: string) => `chat:${chatId}`;

function installMessageListener() {
  if (listenerInstalled) return;
  listenerInstalled = true;
  redisSubscriber.on("message", (channel, payload) => {
    const handler = handlers.get(channel);
    if (handler) handler(JSON.parse(payload) as ChatMessageEvent);
  });
}

export async function publishChatMessage(message: {
  id: string;
  chatId: string;
  senderId: string;
  text: string;
  createdAt: Date;
}): Promise<number> {
  const event: ChatMessageEvent = {
    type: "message.created",
    message: {
      id: message.id,
      chatId: message.chatId,
      senderId: message.senderId,
      text: message.text,
      createdAt: message.createdAt.toISOString(),
    },
  };
  return redisPublisher.publish(chatChannel(message.chatId), JSON.stringify(event));
}

export async function subscribeToChat(
  chatId: string,
  handler: (event: ChatMessageEvent) => void,
): Promise<void> {
  installMessageListener();
  const channel = chatChannel(chatId);
  handlers.set(channel, handler);
  await redisSubscriber.subscribe(channel);
}

export async function unsubscribeFromChat(chatId: string): Promise<void> {
  const channel = chatChannel(chatId);
  handlers.delete(channel);
  await redisSubscriber.unsubscribe(channel);
}
