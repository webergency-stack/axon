import { AxonConnection } from './connection.js';
import 
{ 
    FrameFlags, 
    StandardFrame, 
    StandardOpcode, 
    toBuffer 
} 
from './protocol.js';

export type PubSubMessage =
{
    queue    : string
    topic    : string
    payload  : Buffer
    retained : boolean
    text     : () => string
    json     : <T>() => T
}

export type PubSubHandler = ( message: PubSubMessage ) => void;

export type PublishOptions =
{
    retain ?: boolean
    quorum ?: boolean
}

type SubscriptionBucket =
{
    queue    : string
    pattern  : string
    handlers : Set<PubSubHandler>
}

export function matchesTopic( pattern: string, topic: string ): boolean
{
    if( pattern === '#' || pattern === topic ){ return true }

    const pSegs = pattern.split( '/' );
    const tSegs = topic.split( '/' );
    let i = 0;

    while( i < pSegs.length )
    {
        const p = pSegs[ i ];

        if( p === '#' ){ return true }

        if( i >= tSegs.length ){ return false }

        if( p !== '+' && p !== tSegs[ i ] ){ return false }

        i++;
    }

    return i === tSegs.length;
}

export class AxonPubSub
{
    #connection  : AxonConnection;
    #handlers    : Map<string, SubscriptionBucket> = new Map();
    #unsubscribe : (() => void) | null = null;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
        this.#listenDeliveries();
    }

    async publish
    (
        queue   : string,
        topic   : string,
        payload : Buffer | string | Record<string, any>,
        options : PublishOptions = {}
    ): Promise<{ offset?: number }>
    {
        const dataBuf = toBuffer( payload );

        // Binary framing: [queue_len: u16 BE][queue][topic_len: u16 BE][topic][data]
        const qBuf = Buffer.from( queue, 'utf8' );
        const tBuf = Buffer.from( topic, 'utf8' );
        const body = Buffer.allocUnsafe( 4 + qBuf.length + tBuf.length + dataBuf.length );

        body.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( body, 2 );

        const tOffset = 2 + qBuf.length;
        body.writeUInt16BE( tBuf.length, tOffset );
        tBuf.copy( body, tOffset + 2 );
        dataBuf.copy( body, tOffset + 2 + tBuf.length );

        let flags = 0;

        options.retain && ( flags |= FrameFlags.RETAIN );
        options.quorum !== false && ( flags |= FrameFlags.ACK_QUORUM );

        const resp = await this.#connection.request( StandardOpcode.Publish, body, flags );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Publish error: ${ resp.payload.toString('utf8') }` );
        }

        try
        {
            const json = JSON.parse( resp.payload.toString('utf8') );

            return { offset: json.offset };
        }
        catch( _ )
        {
            return {};
        }
    }

    async publishBatch
    (
        queue    : string,
        topic    : string,
        payloads : Array<Buffer | string | Record<string, any>>,
        options  : { retain?: boolean; quorum?: boolean } = {}
    ): Promise<{ count: number }>
    {
        if( payloads.length === 0 )
        {
            return { count: 0 };
        }

        const qBuf = Buffer.from( queue, 'utf8' );
        const tBuf = Buffer.from( topic, 'utf8' );
        const bufs = payloads.map(( p ) => toBuffer( p ) );
        const totalItemsBytes = bufs.reduce(( acc, b ) => acc + 4 + b.length, 0 );

        const body = Buffer.allocUnsafe( 4 + qBuf.length + tBuf.length + 4 + totalItemsBytes );
        let pos = 0;

        body.writeUInt16BE( qBuf.length, pos );
        pos += 2;
        qBuf.copy( body, pos );
        pos += qBuf.length;

        body.writeUInt16BE( tBuf.length, pos );
        pos += 2;
        tBuf.copy( body, pos );
        pos += tBuf.length;

        body.writeUInt32BE( bufs.length, pos );
        pos += 4;

        for( const b of bufs )
        {
            body.writeUInt32BE( b.length, pos );
            pos += 4;
            b.copy( body, pos );
            pos += b.length;
        }

        let flags = FrameFlags.BATCH;

        options.retain && ( flags |= FrameFlags.RETAIN );
        options.quorum !== false ? ( flags |= FrameFlags.ACK_QUORUM ) : ( flags |= FrameFlags.ACK_LOCAL );

        const resp = await this.#connection.request( StandardOpcode.Publish, body, flags );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `PubSub batch publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ) );

        return { count: json.count ?? payloads.length };
    }

    async subscribe( queue: string, pattern: string, handler: PubSubHandler ): Promise<() => Promise<void>>
    {
        const key = `${ queue }:${ pattern }`;
        let bucket = this.#handlers.get( key );
        const isNew = !bucket;

        if( !bucket )
        {
            bucket =
            {
                queue,
                pattern,
                handlers : new Set()
            };
            this.#handlers.set( key, bucket );
        }

        bucket.handlers.add( handler );

        if( isNew )
        {
            const qBuf = Buffer.from( queue, 'utf8' );
            const pBuf = Buffer.from( pattern, 'utf8' );
            const body = Buffer.allocUnsafe( 4 + qBuf.length + pBuf.length );

            body.writeUInt16BE( qBuf.length, 0 );
            qBuf.copy( body, 2 );

            const pOffset = 2 + qBuf.length;
            body.writeUInt16BE( pBuf.length, pOffset );
            pBuf.copy( body, pOffset + 2 );

            try
            {
                const resp = await this.#connection.request( StandardOpcode.Subscribe, body );

                if( resp.opcode === StandardOpcode.Error )
                {
                    this.#handlers.delete( key );
                    throw new Error( `Subscribe error: ${ resp.payload.toString('utf8') }` );
                }
            }
            catch( err )
            {
                this.#handlers.delete( key );
                throw err;
            }
        }

        return async () =>
        {
            bucket.handlers.delete( handler );

            if( bucket.handlers.size === 0 )
            {
                this.#handlers.delete( key );
            }
        };
    }

    #listenDeliveries(): void
    {
        if( this.#unsubscribe ){ return }

        this.#unsubscribe = this.#connection.onDeliver(( frame: StandardFrame ) =>
        {
            if( frame.opcode !== StandardOpcode.Deliver || frame.payload.length < 4 ){ return }

            try
            {
                const qLen = frame.payload.readUInt16BE( 0 );

                if( frame.payload.length < 2 + qLen + 2 ){ return }

                const queue = frame.payload.subarray( 2, 2 + qLen ).toString('utf8');
                const tOffset = 2 + qLen;
                const tLen = frame.payload.readUInt16BE( tOffset );

                if( frame.payload.length < tOffset + 2 + tLen ){ return }

                const topic = frame.payload.subarray( tOffset + 2, tOffset + 2 + tLen ).toString('utf8');
                const data = frame.payload.subarray( tOffset + 2 + tLen );
                const retained = ( frame.flags & FrameFlags.RETAIN ) !== 0;

                const message: PubSubMessage =
                {
                    queue,
                    topic,
                    payload  : Buffer.from( data ),
                    retained,
                    text     : () => data.toString('utf8'),
                    json     : <T>() => JSON.parse( data.toString('utf8') )
                };

                for( const bucket of this.#handlers.values() )
                {
                    if( bucket.queue === queue && matchesTopic( bucket.pattern, topic ))
                    {
                        for( const handler of bucket.handlers )
                        {
                            handler( message );
                        }
                    }
                }
            }
            catch( err )
            {
                console.error( '[AxonPubSub] Delivery dispatch error:', err );
            }
        });
    }
}
