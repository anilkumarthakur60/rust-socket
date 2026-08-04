# JavaScript / Browser

pusher-server is fully compatible with the official [pusher-js](https://github.com/pusher/pusher-js) SDK.

## Installation

```bash
npm install pusher-js
# or
yarn add pusher-js
# or
pnpm add pusher-js
```

## Basic setup

```js
import Pusher from 'pusher-js'

const pusher = new Pusher('YOUR_APP_KEY', {
  wsHost: 'localhost',       // your pusher-server host
  wsPort: 6001,              // your pusher-server port
  wssPort: 6001,             // same for TLS (handled by reverse proxy)
  forceTLS: false,           // true when using wss:// via reverse proxy
  disableStats: true,        // disable Pusher's hosted stats collection
  enabledTransports: ['ws'], // disable SockJS fallback
  cluster: 'mt1',            // required but ignored by pusher-server
})
```

::: tip
Set `forceTLS: true` and point `wsHost` to your domain when using an Nginx/Cloudflare TLS terminator.
:::

## Public channels

```js
const channel = pusher.subscribe('my-channel')

channel.bind('my-event', (data) => {
  console.log('Event received:', data)
})

// Unsubscribe
pusher.unsubscribe('my-channel')
```

## Private channels

Private channels require your server to sign a token. Set up an auth endpoint first — see [Authentication](/api/authentication).

```js
const pusher = new Pusher('YOUR_APP_KEY', {
  wsHost: 'localhost',
  wsPort: 6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ['ws'],
  cluster: 'mt1',
  authEndpoint: '/broadcasting/auth',  // your server's auth endpoint
  auth: {
    headers: {
      'X-CSRF-Token': document.querySelector('meta[name="csrf-token"]').content,
    },
  },
})

const channel = pusher.subscribe('private-orders-42')

channel.bind('order-updated', (data) => {
  console.log('Order updated:', data)
})
```

## Presence channels

```js
const channel = pusher.subscribe('presence-room-1')

// Fires when subscription succeeds — members contains the current list
channel.bind('pusher:subscription_succeeded', (members) => {
  console.log('Member count:', members.count)
  members.each((member) => {
    console.log(member.id, member.info)
  })
})

// Fires when a new member joins
channel.bind('pusher:member_added', (member) => {
  console.log(`${member.info.name} joined`)
})

// Fires when a member leaves
channel.bind('pusher:member_removed', (member) => {
  console.log(`${member.info.name} left`)
})

// Me — the current user
console.log('My ID:', channel.members.me.id)
```

## Client events (peer-to-peer)

Send events directly to other subscribers without a server round-trip.

```js
// Subscribe to a private or presence channel first
const channel = pusher.subscribe('private-conversation-42')

// Send a client event
channel.trigger('client-typing', { typing: true })

// Receive client events from other subscribers
channel.bind('client-typing', (data) => {
  console.log('Someone is typing:', data.typing)
})
```

::: warning
`enable_client_messages: true` must be set in the app config, and the sender must have finished subscribing (`pusher:subscription_succeeded`); the server drops client events on channels the socket isn't subscribed to.
:::

## Cache channels

A `cache-` channel (or `private-cache-` / `presence-cache-`) delivers its last event, if published within the last 30 minutes, right after you subscribe:

```js
const price = pusher.subscribe('cache-btc-usd')

price.bind('price-update', (data) => render(data))      // cached event first, then live ones
price.bind('pusher:cache_miss', () => fetchCurrentPrice()) // nothing cached yet
```

## User authentication

Sign the connection in as a user so your backend can send events to that user on every device, and terminate their connections. Your backend's endpoint signs the user data (see [User authentication](/api/authentication#user-authentication)).

```js
const pusher = new Pusher('YOUR_APP_KEY', {
  wsHost: 'ws.example.com',
  wssPort: 443,
  forceTLS: true,
  enabledTransports: ['ws', 'wss'],
  disableStats: true,
  cluster: 'mt1',
  userAuthentication: {
    endpoint: '/pusher/user-auth',   // your backend
    transport: 'ajax',
  },
})

pusher.signin()

// Events your backend sends with sendToUser(userId, 'notification', data)
pusher.user.bind('notification', (data) => showToast(data.text))
```

## Connection state

```js
pusher.connection.bind('state_change', ({ current, previous }) => {
  console.log(`Connection: ${previous} → ${current}`)
})

// States: initialized, connecting, connected, unavailable, failed, disconnected

pusher.connection.bind('connected', () => {
  console.log('Socket ID:', pusher.connection.socket_id)
})

pusher.connection.bind('error', (err) => {
  console.error('Connection error:', err)
})

// Manual disconnect / reconnect
pusher.disconnect()
pusher.connect()
```

pusher-js reconnects by itself after network drops and server restarts. The server may also close a connection on purpose: code `4100` when the client is too slow to keep up, or the server or the client's IP is at its connection limit (pusher-js reconnects with backoff); `4009` after a failed sign-in or when your backend terminates the user's connections, `4004` when the app is at its `max_connections`, and `4001` / `4003` for an unknown or disabled app key (pusher-js stays disconnected). Events published while disconnected are not replayed, so refetch important state on `connected`.

## With Vue 3

```js
// plugins/pusher.js
import Pusher from 'pusher-js'

export const pusher = new Pusher(import.meta.env.VITE_PUSHER_APP_KEY, {
  wsHost:           import.meta.env.VITE_PUSHER_HOST ?? 'localhost',
  wsPort:           import.meta.env.VITE_PUSHER_PORT ?? 6001,
  forceTLS:         import.meta.env.VITE_PUSHER_SCHEME === 'https',
  disableStats:     true,
  enabledTransports: ['ws'],
  cluster:          'mt1',
  authEndpoint:     '/broadcasting/auth',
})
```

```vue
<script setup>
import { onMounted, onUnmounted } from 'vue'
import { pusher } from '@/plugins/pusher'

const channel = pusher.subscribe('my-channel')

onMounted(() => {
  channel.bind('my-event', handleEvent)
})

onUnmounted(() => {
  channel.unbind('my-event', handleEvent)
  pusher.unsubscribe('my-channel')
})

function handleEvent(data) {
  console.log(data)
}
</script>
```

## With React

```jsx
import { useEffect, useRef } from 'react'
import Pusher from 'pusher-js'

const pusher = new Pusher(process.env.REACT_APP_PUSHER_KEY, {
  wsHost: process.env.REACT_APP_PUSHER_HOST,
  wsPort: process.env.REACT_APP_PUSHER_PORT,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ['ws'],
  cluster: 'mt1',
})

function usePusherChannel(channelName, eventName, handler) {
  useEffect(() => {
    const channel = pusher.subscribe(channelName)
    channel.bind(eventName, handler)
    return () => {
      channel.unbind(eventName, handler)
      pusher.unsubscribe(channelName)
    }
  }, [channelName, eventName, handler])
}

// Usage
function OrderStatus({ orderId }) {
  usePusherChannel(`private-order-${orderId}`, 'status-changed', (data) => {
    console.log('New status:', data.status)
  })
  return <div>...</div>
}
```

## Environment variables

```bash
# .env (Vite / Create React App)
VITE_PUSHER_APP_KEY=your-app-key
VITE_PUSHER_HOST=localhost
VITE_PUSHER_PORT=6001
VITE_PUSHER_SCHEME=http
```
