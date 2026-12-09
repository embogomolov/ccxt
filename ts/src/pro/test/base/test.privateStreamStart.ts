// NO_AUTO_TRANSPILE
import assert from 'node:assert/strict';
import test from 'node:test';
import Exchange from '../../../base/Exchange.js';
import WsClient from '../../../base/ws/WsClient.js';
import { Future, type FutureInterface } from '../../../base/ws/Future.js';
import { ExchangeError, NetworkError } from '../../../base/errors.js';
import bybit from '../../bybit.js';

function harness () {
    const exchange = new Exchange ({ 'enableRateLimit': false });
    const url = 'wss://example.invalid/private';
    const noop = () => {};
    const client = new WsClient (url, noop, exchange.onError.bind (exchange), exchange.onClose.bind (exchange), noop);
    const connected = Future ();
    connected.resolve (url);
    client.connected = connected;
    client.connect = () => connected;
    const sent: any[] = [];
    client.send = (async (message: any) => { sent.push (message); }) as any;
    exchange.clients[url] = client as any;
    return { exchange, client, url, sent };
}

function nextTurn () {
    return new Promise<void> ((resolve) => setImmediate (resolve));
}

function trackSubscriptions (future: any) {
    const subscribe = future.subscribe.bind (future);
    let active = 0;
    future.subscribe = (onFulfil: (value: any) => void, onReject: (error: any) => void) => {
        active++;
        const unsubscribe = subscribe (onFulfil, onReject);
        let subscribed = true;
        return () => {
            if (subscribed) {
                subscribed = false;
                active--;
            }
            unsubscribe ();
        };
    };
    return () => active;
}

test ('control startup keeps data ownership with the consumer', async () => {
    const { exchange, client, url, sent } = harness ();
    await exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
    assert.equal (client.futures['orders'], undefined);
    assert.equal (sent.length, 1);
    await exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
    assert.equal (sent.length, 1);
    const received = exchange.watch (url, 'orders', { 'op': 'subscribe' }, 'orders');
    client.resolve ([ { 'id': 'first' } ], 'orders');
    assert.deepEqual (await received, [ { 'id': 'first' } ]);
    assert.equal (sent.length, 1);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

test ('watch registers its data waiter before sending', async () => {
    const { exchange, client, url } = harness ();
    client.send = (async () => { client.resolve ([ { 'id': 'first' } ], 'orders'); }) as any;
    const received = exchange.watch (url, 'orders', { 'op': 'subscribe' }, 'orders');
    assert.deepEqual (await received, [ { 'id': 'first' } ]);
});

test ('connection closure settles throttled control work', async () => {
    const { exchange, client, url, sent } = harness ();
    exchange.enableRateLimit = true;
    const entered = Future ();
    client.throttle = async () => {
        entered.resolve (true);
        await new Promise (() => {});
    };
    const startup = exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
    await entered;
    client.onClose ({ 'code': 1000 });
    await assert.rejects (startup, NetworkError);
    await Promise.allSettled (Array.from (client.pendingSubscriptionTasks));
    assert.equal (sent.length, 0);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

for (const failurePoint of [ 'connect', 'throttle', 'send' ]) {
    test ('watchMultiple without subscription hashes reports ' + failurePoint + ' failure and detaches', async () => {
        const { exchange, client, url } = harness ();
        const failure = new NetworkError (failurePoint);
        const subscribers = trackSubscriptions (client.future ('orders'));
        if (failurePoint === 'connect') {
            client.connect = () => Promise.reject (failure);
        } else if (failurePoint === 'throttle') {
            exchange.enableRateLimit = true;
            client.throttle = async () => { throw failure; };
        } else {
            client.send = async () => { throw failure; };
        }
        await assert.rejects (exchange.watchMultiple (url, [ 'orders' ], { 'op': 'subscribe' }), (error) => error === failure);
        await Promise.allSettled (Array.from (client.pendingSubscriptionTasks));
        assert.equal (subscribers (), 0);
        assert.equal (client.pendingSubscriptionTasks.size, 0);
        await client.close ();
    });
}

test ('anonymous startup waits for send and propagates its failure without a data waiter', async () => {
    const { exchange, client, url } = harness ();
    const entered = Future ();
    const sending = Future ();
    client.send = () => { entered.resolve (true); return sending; };
    const startup = exchange.startSubscription (url, { 'op': 'subscribe' });
    let settled = false;
    startup.then (() => { settled = true; }, () => { settled = true; });
    await entered;
    await nextTurn ();
    assert.equal (settled, false);
    assert.deepEqual (Object.keys (client.futures), []);
    const failure = new NetworkError ('send');
    sending.reject (failure);
    await assert.rejects (startup, (error) => error === failure);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

test ('explicit empty hashes and missing messages preserve no-send behavior', async () => {
    const { exchange, url, sent } = harness ();
    await exchange.startSubscription (url, { 'op': 'subscribe' }, []);
    await exchange.startSubscription (url);
    await exchange.startSubscription (url, null);
    assert.equal (sent.length, 0);
});

test ('shared and mixed subscription hashes wait only for their own sends', async () => {
    const { exchange, client, url, sent } = harness ();
    const sends: Record<string, FutureInterface> = { 'orders': Future (), 'trades': Future (), 'positions': Future () };
    client.send = (message) => { sent.push (message); return sends[message.channel]; };
    const first = exchange.scheduleSubscription (client, url, { 'channel': 'orders' }, [ 'orders', 'orders:alias' ], undefined, 0);
    const repeated = exchange.scheduleSubscription (client, url, { 'channel': 'orders' }, [ 'orders', 'orders:alias' ], undefined, 0);
    const unrelated = exchange.scheduleSubscription (client, url, { 'channel': 'positions' }, [ 'positions' ], undefined, 0);
    const mixed = exchange.scheduleSubscription (client, url, { 'channel': 'trades' }, [ 'orders', 'trades' ], undefined, 0);
    assert.equal (first.pending.length, 1);
    assert.deepEqual (repeated.pending, first.pending);
    assert.equal (mixed.pending.length, 2);
    assert.ok (mixed.pending.includes (first.pending[0]));
    assert.ok (!mixed.pending.includes (unrelated.pending[0]));
    const noMessage = exchange.scheduleSubscription (client, url, undefined, [ 'trades' ], undefined, 0);
    assert.equal (noMessage.pending[0], client.subscriptionTasks['trades']);
    sends['orders'].resolve (true);
    sends['trades'].resolve (true);
    await Promise.all (mixed.pending);
    assert.equal (client.pendingSubscriptionTasks.size, 1);
    sends['positions'].resolve (true);
    await Promise.all (unrelated.pending);
    assert.equal (sent.length, 3);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

test ('replacement operation does not wait for an obsolete hash mapping', async () => {
    const { exchange, client, url } = harness ();
    const sends: Record<string, FutureInterface> = { 'first': Future (), 'second': Future () };
    client.send = (message) => sends[message.name];
    const first = exchange.scheduleSubscription (client, url, { 'name': 'first' }, [ 'orders' ], undefined, 0);
    delete client.subscriptions['orders'];
    const second = exchange.scheduleSubscription (client, url, { 'name': 'second' }, [ 'orders' ], undefined, 0);
    assert.equal (second.pending.length, 1);
    assert.notEqual (second.pending[0], first.pending[0]);
    sends['first'].resolve (true);
    await Promise.all (first.pending);
    assert.equal (client.subscriptionTasks['orders'], second.pending[0]);
    sends['second'].resolve (true);
    await Promise.all (second.pending);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

for (const settlement of [ 'resolve', 'reject' ] as const) {
    test ('external race ' + settlement + ' detaches inputs and preserves another observer', async () => {
        const source = Future ();
        const subscribers = trackSubscriptions (source);
        const first = Future.race ([ source ]);
        const second = Future.race ([ source ]);
        const value = (settlement === 'resolve') ? 'external' : new Error ('external');
        const observed = (settlement === 'resolve') ? first : assert.rejects (first, (error) => error === value);
        first[settlement] (value);
        assert.equal (subscribers (), 1);
        source.resolve ('payload');
        await observed;
        assert.equal (await second, 'payload');
        assert.equal (subscribers (), 0);
    });
}

test ('data race keeps synchronous delivery and releases an already-settled winner', async () => {
    const source = Future ();
    const result: any = Future.race ([ source ]);
    let delivered = false;
    result.subscribe (() => { delivered = true; }, assert.fail);
    source.resolve ('payload');
    assert.equal (delivered, true);
    assert.equal (await result, 'payload');
    const loser = Future ();
    const loserSubscribers = trackSubscriptions (loser);
    const winnerSubscribers = trackSubscriptions (source);
    assert.equal (await Future.race ([ loser, source ]), 'payload');
    assert.equal (loserSubscribers (), 0);
    assert.equal (winnerSubscribers (), 0);
    loser.reject (new Error ('late loser'));
});

test ('race setup failure releases registered inputs and keeps the original exception', () => {
    const source = Future ();
    const subscribers = trackSubscriptions (source);
    const failure = new Error ('subscribe');
    const broken = { 'subscribe': () => { throw failure; } };
    assert.throws (() => Future.race ([ source, broken ]), (error) => error === failure);
    assert.equal (subscribers (), 0);
    source.reject (new Error ('late source'));
});

test ('failed Promise observation does not leave a poisoned cache entry', async () => {
    const source = Promise.resolve ('payload');
    const then = source.then;
    const failure = new Error ('then');
    source.then = () => { throw failure; };
    assert.throws (() => Future.raceAsync ([ source ]), (error) => error === failure);
    source.then = then;
    assert.equal (await Future.raceAsync ([ source ]), 'payload');
});

test ('repeated startup observes the close signal once and keeps no completed tasks', async () => {
    const { exchange, client, url, sent } = harness ();
    const then = client.subscriptionClosed.then;
    let observations = 0;
    client.subscriptionClosed.then = function (this: Promise<any>, ...args: Parameters<typeof then>) {
        observations++;
        return then.apply (this, args);
    } as typeof then;
    for (let iteration = 0; iteration < 100; iteration++) {
        await exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
        assert.equal (client.pendingSubscriptionTasks.size, 0);
        assert.deepEqual (Object.keys (client.subscriptionTasks), []);
    }
    assert.equal (observations, 1);
    assert.equal (sent.length, 1);
    await client.close ();
});

test ('repeated failed watches do not retain data observers', async () => {
    const { exchange, client, url } = harness ();
    const subscribers = trackSubscriptions (client.future ('orders'));
    const failure = new NetworkError ('send');
    client.send = async () => { throw failure; };
    for (let iteration = 0; iteration < 100; iteration++) {
        await assert.rejects (exchange.watchMultiple (url, [ 'orders' ], { 'op': 'subscribe' }), (error) => error === failure);
        assert.equal (subscribers (), 0);
        assert.equal (client.pendingSubscriptionTasks.size, 0);
    }
    await client.close ();
});

test ('close interrupts a throttle Future that adopts a pending Promise', async () => {
    const { exchange, client, url, sent } = harness ();
    exchange.enableRateLimit = true;
    const adopted = Future ();
    const throttle = Future ();
    throttle.resolve (adopted);
    const entered = Future ();
    client.throttle = () => { entered.resolve (true); return throttle; };
    const startup = exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
    const rejected = assert.rejects (startup);
    await entered;
    await client.close ();
    await rejected;
    assert.equal (client.pendingSubscriptionTasks.size, 0);
    assert.equal (sent.length, 0);
    adopted.reject (new Error ('late throttle'));
    await nextTurn ();
});

test ('shared pending throttle has one observer across closed clients', async () => {
    const throttle = Future ();
    const then = throttle.then;
    let observations = 0;
    throttle.then = function (this: Promise<any>, ...args: Parameters<typeof then>) {
        observations++;
        return then.apply (this, args);
    } as typeof then;
    for (let iteration = 0; iteration < 20; iteration++) {
        const { exchange, client, url, sent } = harness ();
        exchange.enableRateLimit = true;
        const entered = Future ();
        client.throttle = () => { entered.resolve (true); return throttle; };
        const startup = exchange.startSubscription (url, { 'op': 'subscribe' }, [ 'orders' ]);
        const rejected = assert.rejects (startup);
        await entered;
        await client.close ();
        await rejected;
        assert.equal (sent.length, 0);
        assert.equal (client.pendingSubscriptionTasks.size, 0);
    }
    assert.equal (observations, 1);
    throttle.reject (new Error ('late throttle'));
    await nextTurn ();
});

for (const settlement of [ 'resolve', 'reject' ] as const) {
    test ('Promise cache expires before reentrant ' + settlement + ' observation', async () => {
        let settle!: (value: any) => void;
        const source = new Promise ((resolve, reject) => {
            settle = (settlement === 'resolve') ? resolve : reject;
        });
        const first: any = Future.raceAsync ([ source ]);
        const observed = (settlement === 'reject') ? assert.rejects (first) : first;
        let reentrant;
        const observe = () => {
            const ready = Future ();
            ready.resolve ('synchronous');
            reentrant = Future.race ([ source, ready ]);
        };
        first.subscribe (observe, observe);
        settle ((settlement === 'resolve') ? 'native' : new Error ('native'));
        await observed;
        await nextTurn ();
        assert.equal (await reentrant, 'synchronous');
    });
}

test ('Promise normalization preserves thenable observations and settled-input order', async () => {
    let count = 0;
    const thenable = { 'then': (resolve: (value: number) => void) => { resolve (++count); } };
    assert.equal (await Future.raceAsync ([ thenable ]), 1);
    assert.equal (await Future.raceAsync ([ thenable ]), 2);
    const rejected = Promise.reject (new Error ('rejected'));
    await assert.rejects (Future.raceAsync ([ rejected ]));
    assert.equal (await Future.raceAsync ([ Promise.resolve ('first'), rejected ]), 'first');
});

test ('connected failure across 3 parallel subscriptions calls client.onError once and avoids unhandled rejections', async () => {
    const { exchange, client, url } = harness ();
    const pendingConnect = Future ();
    client.connected = pendingConnect;
    client.connect = () => pendingConnect;
    let onErrorCalls = 0;
    const originalOnError = client.onError.bind (client);
    client.onError = (error: any) => {
        onErrorCalls++;
        originalOnError (error);
    };
    const tasks = [
        exchange.startSubscription (url, { 'op': 'subscribe', 'req_id': '1' }, [ 'orders' ], undefined, '1'),
        exchange.startSubscription (url, { 'op': 'subscribe', 'req_id': '2' }, [ 'myTrades' ], undefined, '2'),
        exchange.startSubscription (url, { 'op': 'subscribe', 'req_id': '3' }, [ 'positions' ], undefined, '3'),
    ];
    await nextTurn ();
    const dialError = new NetworkError ('handshake failed');
    client.onError (dialError);
    pendingConnect.reject (dialError);
    const settled = await Promise.allSettled (tasks);
    assert.equal (settled.every ((entry) => entry.status === 'rejected' && entry.reason === dialError), true);
    assert.equal (onErrorCalls, 1);
    assert.deepEqual (Object.keys (client.subscriptions), []);
    assert.equal (client.futures['1'], undefined);
    assert.equal (client.futures['2'], undefined);
    assert.equal (client.futures['3'], undefined);
    assert.equal (client.pendingSubscriptionTasks.size, 0);
});

test ('rollback is owner-scoped, send failure cleans ackFuture, and watch preserves socket on ACK ExchangeError', async () => {
    // 1. Obsolete task failing on ACK must not roll back a replacement task's subscription
    const { exchange, client, url } = harness ();
    const firstEntered = Future ();
    const secondEntered = Future ();
    let sendCalls = 0;
    client.send = (() => {
        sendCalls++;
        if (sendCalls === 1) {
            firstEntered.resolve (true);
        } else {
            secondEntered.resolve (true);
        }
        return Promise.resolve ();
    }) as any;
    const first = exchange.startSubscription (url, { 'op': 'subscribe', 'req_id': 'ack-1' }, [ 'orders' ], { 'id': 'ack-1' }, 'ack-1');
    await firstEntered;
    delete client.subscriptions['orders'];
    const second = exchange.startSubscription (url, { 'op': 'subscribe', 'req_id': 'ack-2' }, [ 'orders' ], { 'id': 'ack-2' }, 'ack-2');
    await secondEntered;
    const firstFailure = new ExchangeError ('stale subscribe rejected');
    client.reject (firstFailure, 'ack-1');
    await assert.rejects (first, (error) => error === firstFailure);
    assert.deepEqual (client.subscriptions['orders'], { 'id': 'ack-2' });
    assert.equal (client.futures['ack-1'], undefined);
    client.resolve ({ 'ok': true }, 'ack-2');
    await second;
    assert.deepEqual (client.subscriptions['orders'], { 'id': 'ack-2' });
    await client.close ();

    // 2. Send failure rolls back owned subscription, notifies client.onError once, and cleans ackFuture
    const sendHarness = harness ();
    const sendGate = Future ();
    const sendStarted = Future ();
    sendHarness.client.send = (() => {
        sendStarted.resolve (true);
        return sendGate;
    }) as any;
    let sendOnErrorCalls = 0;
    const originalSendOnError = sendHarness.client.onError.bind (sendHarness.client);
    sendHarness.client.onError = (error: any) => {
        sendOnErrorCalls++;
        originalSendOnError (error);
    };
    const failingSend = sendHarness.exchange.startSubscription (sendHarness.url, { 'op': 'subscribe', 'req_id': 'ack-send' }, [ 'orders' ], { 'id': 'ack-send' }, 'ack-send');
    await sendStarted;
    const sendFailure = new NetworkError ('send failed');
    sendHarness.client.reject (sendFailure, 'ack-send');
    sendGate.reject (sendFailure);
    await assert.rejects (failingSend, (error) => error === sendFailure);
    assert.equal (sendOnErrorCalls, 1);
    assert.equal ('orders' in sendHarness.client.subscriptions, false);
    assert.equal (sendHarness.client.futures['ack-send'], undefined);
    await sendHarness.client.close ();

    // 3. watch attached to an in-flight ACK-backed subscription must not call client.onError on ExchangeError
    const ackHarness = harness ();
    const ackEntered = Future ();
    ackHarness.client.send = (() => {
        ackEntered.resolve (true);
        return Promise.resolve ();
    }) as any;
    let ackOnErrorCalls = 0;
    const ackOriginalOnError = ackHarness.client.onError.bind (ackHarness.client);
    ackHarness.client.onError = (error: any) => {
        ackOnErrorCalls++;
        ackOriginalOnError (error);
    };
    const startPromise = ackHarness.exchange.startSubscription (ackHarness.url, { 'op': 'subscribe', 'req_id': 'ack-err' }, [ 'orders' ], { 'id': 'ack-err' }, 'ack-err');
    const watchPromise = ackHarness.exchange.watch (ackHarness.url, 'orders', { 'op': 'subscribe', 'req_id': 'ack-err' }, 'orders', { 'id': 'ack-err' });
    await ackEntered;
    const exchangeFailure = new ExchangeError ('invalid topic');
    ackHarness.client.reject (exchangeFailure, 'ack-err');
    await assert.rejects (startPromise, (error) => error === exchangeFailure);
    await assert.rejects (watchPromise, (error) => error === exchangeFailure);
    assert.equal (ackOnErrorCalls, 0);
    assert.equal (ackHarness.client.subscriptionsStopped, false);
    assert.equal (ackHarness.exchange.clients[ackHarness.url], ackHarness.client);
    await ackHarness.client.close ();
});

test ('startSubscription consumes and clears client.rejections', async () => {
    const { exchange, client, url } = harness ();
    const stickyError = new ExchangeError ('rejected before start');
    client.rejections['orders'] = stickyError;
    await assert.rejects (exchange.startSubscription (url, undefined, [ 'orders' ]), (error) => error === stickyError);
    assert.equal ('orders' in client.rejections, false);
    await exchange.startSubscription (url, undefined, [ 'orders' ]);
    await client.close ();
});

test ('bybit startOrders waits for req_id ACK, shares parallel ACK, is idempotent, and preserves socket on failure', async () => {
    const exchange = new bybit ({ 'enableRateLimit': false });
    exchange.markets = {};
    const url = 'wss://example.invalid/private';
    exchange.authenticate = async () => {};
    exchange.getUrlByMarketType = async () => url;
    exchange.getPrivateType = () => 'unified';
    const noop = () => {};
    const client = new WsClient (url, exchange.handleMessage.bind (exchange), exchange.onError.bind (exchange), exchange.onClose.bind (exchange), noop);
    const connected = Future ();
    connected.resolve (url);
    client.connected = connected;
    client.connect = () => connected;
    const sent: any[] = [];
    let sendSignal = Future ();
    client.send = (async (message: any) => {
        sent.push (message);
        sendSignal.resolve (true);
    }) as any;
    exchange.clients[url] = client as any;
    try {
        const first = exchange.startOrders ();
        const second = exchange.startOrders ();
        await sendSignal;
        await nextTurn ();
        assert.equal (sent.length, 1);
        let firstSettled = false;
        first.then (() => { firstSettled = true; }, () => { firstSettled = true; });
        await nextTurn ();
        assert.equal (firstSettled, false);
        const reqId = String (sent[0]['req_id']);
        exchange.handleMessage (client, { 'op': 'subscribe', 'success': true, 'req_id': reqId });
        await Promise.all ([ first, second ]);
        assert.equal (client.futures[reqId], undefined);
        // Repeated startOrders is idempotent
        await exchange.startOrders ();
        assert.equal (sent.length, 1);

        // Rejected subscribe ACK raises ExchangeError without closing socket and clears rejections
        sendSignal = Future ();
        const rejectedStart = exchange.startMyTrades ();
        await sendSignal;
        const rejectedReqId = String (sent[sent.length - 1]['req_id']);
        exchange.handleMessage (client, {
            'op': 'subscribe',
            'success': false,
            'req_id': rejectedReqId,
            'ret_msg': 'invalid topic',
        });
        await assert.rejects (rejectedStart, ExchangeError);
        assert.equal (client.subscriptionsStopped, false);
        assert.equal (exchange.clients[url], client);
        assert.equal ('myTrades' in client.subscriptions, false);
        assert.equal ('myTrades' in client.rejections, false);
        assert.equal (client.futures[rejectedReqId], undefined);

        // Subsequent retry on the same live socket succeeds
        sendSignal = Future ();
        const retryStart = exchange.startMyTrades ();
        await sendSignal;
        const retryReqId = String (sent[sent.length - 1]['req_id']);
        exchange.handleMessage (client, { 'op': 'subscribe', 'success': true, 'req_id': retryReqId });
        await retryStart;
        assert.equal ('myTrades' in client.subscriptions, true);
    } finally {
        await exchange.close ();
    }
});
