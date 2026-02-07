# Laravel / PHP

pusher-server works as a drop-in backend for Laravel Broadcasting, Laravel Echo, and the official Pusher PHP SDK.

## Laravel Broadcasting

### 1. Install dependencies

```bash
composer require pusher/pusher-php-server
npm install laravel-echo pusher-js
```

### 2. Configure `.env`

```bash
BROADCAST_CONNECTION=pusher

PUSHER_APP_ID=app-1
PUSHER_APP_KEY=app-key-1
PUSHER_APP_SECRET=app-secret-1
PUSHER_HOST=localhost
PUSHER_PORT=6001
PUSHER_SCHEME=http
PUSHER_APP_CLUSTER=mt1
```

### 3. `config/broadcasting.php`

```php
'pusher' => [
    'driver'  => 'pusher',
    'key'     => env('PUSHER_APP_KEY'),
    'secret'  => env('PUSHER_APP_SECRET'),
    'app_id'  => env('PUSHER_APP_ID'),
    'options' => [
        'cluster'   => env('PUSHER_APP_CLUSTER', 'mt1'),
        'host'      => env('PUSHER_HOST', 'localhost'),
        'port'      => env('PUSHER_PORT', 6001),
        'scheme'    => env('PUSHER_SCHEME', 'http'),
        'encrypted' => false,
        'useTLS'    => env('PUSHER_SCHEME', 'http') === 'https',
    ],
],
```

### 4. Laravel Echo (frontend)

```js
// resources/js/bootstrap.js
import Echo from 'laravel-echo'
import Pusher from 'pusher-js'
window.Pusher = Pusher

window.Echo = new Echo({
  broadcaster:       'pusher',
  key:               import.meta.env.VITE_PUSHER_APP_KEY,
  wsHost:            import.meta.env.VITE_PUSHER_HOST ?? window.location.hostname,
  wsPort:            import.meta.env.VITE_PUSHER_PORT ?? 6001,
  wssPort:           import.meta.env.VITE_PUSHER_PORT ?? 6001,
  forceTLS:          (import.meta.env.VITE_PUSHER_SCHEME ?? 'http') === 'https',
  enabledTransports: ['ws', 'wss'],
  disableStats:      true,
  cluster:           import.meta.env.VITE_PUSHER_APP_CLUSTER ?? 'mt1',
})
```

### 5. Broadcasting from Laravel

```php
// app/Events/OrderShipped.php
class OrderShipped implements ShouldBroadcast
{
    use Dispatchable, InteractsWithSockets, SerializesModels;

    public function __construct(public Order $order) {}

    public function broadcastOn(): array
    {
        return [
            new PrivateChannel("orders.{$this->order->id}"),
        ];
    }

    public function broadcastAs(): string
    {
        return 'order.shipped';
    }
}

// Dispatch
OrderShipped::dispatch($order);
// or
broadcast(new OrderShipped($order))->toOthers();
```

### 6. Channel authorization

```php
// routes/channels.php
use App\Models\Order;
use Illuminate\Support\Facades\Broadcast;

Broadcast::channel('orders.{orderId}', function ($user, $orderId) {
    return $user->id === Order::findOrFail($orderId)->user_id;
});

// Presence channel
Broadcast::channel('chat.{roomId}', function ($user, $roomId) {
    if ($user->canJoin($roomId)) {
        return [
            'id'   => $user->id,
            'name' => $user->name,
        ];
    }
});
```

### 7. Listening on the frontend

```js
// Public channel
Echo.channel('announcements')
    .listen('AnnouncementPosted', (e) => {
        console.log(e.announcement)
    })

// Private channel
Echo.private(`orders.${orderId}`)
    .listen('OrderShipped', (e) => {
        console.log('Your order shipped!', e.order)
    })

// Presence channel
Echo.join(`chat.${roomId}`)
    .here((users) => { /* initial member list */ })
    .joining((user) => { /* user joined */ })
    .leaving((user) => { /* user left */ })
    .listen('MessagePosted', (e) => { /* new message */ })

// Client events
Echo.private('conversation.42')
    .listenForWhisper('typing', (e) => {
        console.log(e.name, 'is typing...')
    })

// Send a whisper (client event)
Echo.private('conversation.42').whisper('typing', { name: 'Alice' })
```

---

## Direct Pusher PHP SDK

For non-Laravel PHP apps:

```php
use Pusher\Pusher;

$pusher = new Pusher(
    appKey:     'app-key-1',
    appSecret:  'app-secret-1',
    appId:      'app-1',
    options: [
        'host'   => 'localhost',
        'port'   => 6001,
        'scheme' => 'http',
        'useTLS' => false,
    ]
);

// Broadcast an event
$pusher->trigger('my-channel', 'my-event', ['message' => 'hello']);

// Multiple channels
$pusher->triggerBatch([
    ['channel' => 'channel-1', 'name' => 'event', 'data' => ['value' => 1]],
    ['channel' => 'channel-2', 'name' => 'event', 'data' => ['value' => 2]],
]);

// Get channel info
$info = $pusher->getChannelInfo('my-channel', ['info' => 'subscription_count']);

// Authenticate a private channel (in your auth endpoint)
$auth = $pusher->authorizeChannel($_POST['channel_name'], $_POST['socket_id']);
echo json_encode($auth);

// Authenticate a presence channel
$userData = ['user_id' => auth()->id(), 'user_info' => ['name' => auth()->user()->name]];
$auth = $pusher->authorizePresenceChannel($_POST['channel_name'], $_POST['socket_id'], $_POST['user_id'] ?? '', $userData);
echo json_encode($auth);
```

---

## Verifying webhooks in PHP

```php
use Pusher\Pusher;

$pusher = new Pusher('app-key-1', 'app-secret-1', 'app-1');

$webhook = $pusher->webhook(
    headers: getallheaders(),
    body:    file_get_contents('php://input')
);

foreach ($webhook->get_events() as $event) {
    match ($event['name']) {
        'channel_occupied' => handleOccupied($event['channel']),
        'channel_vacated'  => handleVacated($event['channel']),
        'member_added'     => handleMemberAdded($event['channel'], $event),
        'member_removed'   => handleMemberRemoved($event['channel'], $event),
        default            => null,
    };
}
```
