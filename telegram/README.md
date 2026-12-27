# Telegram link

Two-way chat with Claude, plus dummy bet results, in one Telegram chat.

1. In Telegram, message [@BotFather](https://t.me/BotFather), send `/newbot`, and follow the questions. It gives you a bot key.
2. Double-click `1 - Connect Telegram`, paste the key, and send the six-digit code to your bot. Only your account is allowed in.
3. Double-click `2 - Start Telegram chat` and leave the window open. Chat works only while it is open.

**What arrives by itself, even with the chat window closed:** a daily summary after 19:00, a note when bets finish, and a warning if the live bot fails.

**Good to know**
- The key and your user number are kept in `%LOCALAPPDATA%\polymarket-tracker\telegram`, outside OneDrive and this folder. Never paste the key into a chat.
- Telegram bot chats are not end-to-end encrypted. Do not send passwords or keys.
- When Claude needs permission for something, it asks in the same chat.
- The plugin is Anthropic's official one, switched off everywhere except in this launcher, because only one Claude window can use the bot at a time.
- To disconnect: send `/revoke` to BotFather, then delete the folder above.
