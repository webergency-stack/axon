import { AxonAdmin } from './admin.js';
import { AxonConnection, ConnectionOptions } from './connection.js';
import { AxonPubSub } from './pubsub.js';
import { AxonStream } from './stream.js';
import { AxonWorkQueue } from './work-queue.js';

export class AxonClient
{
    #connection  : AxonConnection;
    #pubsub      : AxonPubSub;
    #workQueue   : AxonWorkQueue;
    #stream      : AxonStream;
    #admin       : AxonAdmin;

    constructor( options: ConnectionOptions = {} )
    {
        this.#connection = new AxonConnection( options );
        this.#pubsub = new AxonPubSub( this.#connection );
        this.#workQueue = new AxonWorkQueue( this.#connection );
        this.#stream = new AxonStream( this.#connection );
        this.#admin = new AxonAdmin( this.#connection );
    }

    get connection(): AxonConnection
    {
        return this.#connection;
    }

    get pubsub(): AxonPubSub
    {
        return this.#pubsub;
    }

    get topic(): AxonPubSub
    {
        return this.#pubsub;
    }

    get workQueue(): AxonWorkQueue
    {
        return this.#workQueue;
    }

    get queue(): AxonWorkQueue
    {
        return this.#workQueue;
    }

    get stream(): AxonStream
    {
        return this.#stream;
    }

    get admin(): AxonAdmin
    {
        return this.#admin;
    }

    get offlineQueueLength(): number
    {
        return this.#connection.offlineQueueLength;
    }

    get serverInfo(): import('./protocol.js').HandshakeResponse | null
    {
        return this.#connection.handshakeResult;
    }

    async connect(): Promise<this>
    {
        await this.#connection.connect();

        return this;
    }

    async disconnect(): Promise<void>
    {
        await this.#connection.disconnect();
    }
}
