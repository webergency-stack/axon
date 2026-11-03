import { AxonConnection } from './connection.js';
import 
{ 
    DEFAULT_CLUSTER_SHARDS,
    FrameFlags, 
    StandardOpcode, 
    shardIdForPartition,
    toBuffer 
} 
from './protocol.js';

export type StreamRecord =
{
    offset  : number
    payload : Buffer
    text    : () => string
    json    : <T>() => T
}

export type StreamRecordWithPartition = StreamRecord &
{
    partition : number
}

export type ConsumeOptions =
{
    pollIntervalMs ?: number
    batchSize      ?: number
    partitions     ?: number[]
}

export type StreamConsumerHandle =
{
    stop : () => void
}

export class AxonStream
{
    #connection: AxonConnection;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
    }

    async publish
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>,
        options ?: { key?: string; partition?: number }
    ): Promise<{ offset: number; partition: number }>
    {
        const dataBuf = toBuffer( payload );

        let body: Buffer;

        if( options?.partition !== undefined )
        {
            body = Buffer.from( JSON.stringify(
            {
                queue,
                partition : options.partition,
                key       : options.key,
                payload   : Array.from( dataBuf )
            }));
        }
        else
        {
            const keyStr = options?.key ?? '';
            const qBuf = Buffer.from( queue, 'utf8' );
            const kBuf = Buffer.from( keyStr, 'utf8' );
            body = Buffer.allocUnsafe( 4 + qBuf.length + kBuf.length + dataBuf.length );

            let pos = 0;
            body.writeUInt16BE( qBuf.length, pos );
            pos += 2;
            qBuf.copy( body, pos );
            pos += qBuf.length;

            body.writeUInt16BE( kBuf.length, pos );
            pos += 2;
            if( kBuf.length > 0 )
            {
                kBuf.copy( body, pos );
                pos += kBuf.length;
            }

            dataBuf.copy( body, pos );
        }

        const resp = await this.#connection.request( StandardOpcode.Publish, body, FrameFlags.ACK_QUORUM );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Stream publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ) );

        return {
            offset    : json.offset ?? 0,
            partition : json.partition ?? 0
        };
    }

    async publishBatch
    (
        queue    : string,
        payloads : Array<Buffer | string | Record<string, any>>
    ): Promise<{ count: number }>
    {
        if( payloads.length === 0 )
        {
            return { count: 0 };
        }

        const qBuf = Buffer.from( queue, 'utf8' );
        const bufs = payloads.map(( p ) => toBuffer( p ) );
        const totalItemsBytes = bufs.reduce(( acc, b ) => acc + 4 + b.length, 0 );

        const body = Buffer.allocUnsafe( 4 + qBuf.length + 4 + totalItemsBytes );
        let pos = 0;

        body.writeUInt16BE( qBuf.length, pos );
        pos += 2;
        qBuf.copy( body, pos );
        pos += qBuf.length;

        body.writeUInt16BE( 0, pos );
        pos += 2;

        body.writeUInt32BE( bufs.length, pos );
        pos += 4;

        for( const b of bufs )
        {
            body.writeUInt32BE( b.length, pos );
            pos += 4;
            b.copy( body, pos );
            pos += b.length;
        }

        const resp = await this.#connection.request(
            StandardOpcode.Publish,
            body,
            FrameFlags.BATCH | FrameFlags.ACK_QUORUM
        );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Stream batch publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ) );

        return { count: json.count ?? payloads.length };
    }

    async fetch
    (
        queue     : string,
        groupId   : string,
        offset    : number,
        maxCount  = 100,
        partition = 0
    ): Promise<StreamRecord[]>
    {
        const qBuf = Buffer.from( queue, 'utf8' );
        const gBuf = Buffer.from( groupId, 'utf8' );
        const reqBuf = Buffer.allocUnsafe( 2 + qBuf.length + 2 + gBuf.length + 8 + 4 + 4 );

        let pos = 0;
        reqBuf.writeUInt16BE( qBuf.length, pos );
        pos += 2;
        qBuf.copy( reqBuf, pos );
        pos += qBuf.length;

        reqBuf.writeUInt16BE( gBuf.length, pos );
        pos += 2;
        gBuf.copy( reqBuf, pos );
        pos += gBuf.length;

        reqBuf.writeBigUInt64BE( BigInt( offset ), pos );
        pos += 8;
        reqBuf.writeUInt32BE( maxCount, pos );
        pos += 4;
        reqBuf.writeUInt32BE( partition, pos );

        const resp = await this.#connection.request( StandardOpcode.FetchOffset, reqBuf );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `FetchOffset error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const buf = resp.payload;

        // Binary response decoding: [count: u32 BE][(offset: u64, ts: u64, key_len: u16, key, payload_len: u32, payload)]
        if( buf.length >= 4 && buf[ 0 ] !== 0x5B && buf[ 0 ] !== 0x7B )
        {
            const count = buf.readUInt32BE( 0 );
            const records: StreamRecord[] = [];
            let idx = 4;

            for( let i = 0; i < count && idx + 22 <= buf.length; i++ )
            {
                const recOffset = Number( buf.readBigUInt64BE( idx ) );
                idx += 8;
                // timestamp_ms
                idx += 8;
                const keyLen = buf.readUInt16BE( idx );
                idx += 2;
                idx += keyLen;

                if( idx + 4 > buf.length )
                {
                    break;
                }

                const payloadLen = buf.readUInt32BE( idx );
                idx += 4;
                const recPayload = buf.subarray( idx, idx + payloadLen );
                idx += payloadLen;

                records.push(
                {
                    offset  : recOffset,
                    payload : recPayload,
                    text    : () => recPayload.toString( 'utf8' ),
                    json    : <T>() => JSON.parse( recPayload.toString( 'utf8' ) )
                });
            }

            return records;
        }

        // Fallback JSON parsing
        const rawList = JSON.parse( buf.toString( 'utf8' ) ) as Array<{
            offset  : number
            payload : number[] | string
        }>;

        return rawList.map(( r ) =>
        {
            const b = Array.isArray( r.payload )
                ? Buffer.from( r.payload )
                : Buffer.from( r.payload, 'utf8' );

            return {
                offset  : r.offset,
                payload : b,
                text    : () => b.toString( 'utf8' ),
                json    : <T>() => JSON.parse( b.toString( 'utf8' ) )
            };
        });
    }

    async commitOffset
    (
        queue     : string,
        groupId   : string,
        offset    : number,
        partition = 0
    ): Promise<void>
    {
        const qBuf = Buffer.from( queue, 'utf8' );
        const gBuf = Buffer.from( groupId, 'utf8' );
        const reqBuf = Buffer.allocUnsafe( 2 + qBuf.length + 2 + gBuf.length + 8 + 4 );

        let pos = 0;
        reqBuf.writeUInt16BE( qBuf.length, pos );
        pos += 2;
        qBuf.copy( reqBuf, pos );
        pos += qBuf.length;

        reqBuf.writeUInt16BE( gBuf.length, pos );
        pos += 2;
        gBuf.copy( reqBuf, pos );
        pos += gBuf.length;

        reqBuf.writeBigUInt64BE( BigInt( offset ), pos );
        pos += 8;
        reqBuf.writeUInt32BE( partition, pos );

        const resp = await this.#connection.request( StandardOpcode.CommitOffset, reqBuf );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `CommitOffset error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    shardForPartition( queue: string, partition: number, shardCount = DEFAULT_CLUSTER_SHARDS ): number
    {
        return shardIdForPartition( queue, partition, shardCount );
    }

    consume
    (
        queue    : string,
        groupId  : string,
        handler  : ( record: StreamRecordWithPartition ) => Promise<void> | void,
        options ?: ConsumeOptions
    ): StreamConsumerHandle
    {
        const assignedPartitions = options?.partitions ?? [ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 ];
        const pollIntervalMs = options?.pollIntervalMs ?? 50;
        const batchSize = options?.batchSize ?? 50;

        let running = true;
        let sleepTimer: NodeJS.Timeout | null = null;
        const partitionOffsets: Map<number, number> = new Map();

        const loop = async () =>
        {
            while( running )
            {
                let processedAny = false;

                for( const p of assignedPartitions )
                {
                    if( !running )
                    {
                        break;
                    }

                    const currentOffset = partitionOffsets.get( p ) ?? 0;

                    try
                    {
                        const records = await this.fetch( queue, groupId, currentOffset, batchSize, p );

                        if( records.length > 0 )
                        {
                            processedAny = true;

                            for( const rec of records )
                            {
                                await handler( { ...rec, partition: p } );
                                partitionOffsets.set( p, rec.offset + 1 );
                            }

                            const nextOff = partitionOffsets.get( p )!;
                            await this.commitOffset( queue, groupId, nextOff, p );
                        }
                    }
                    catch( _err )
                    {
                        // Resilient loop: continue on next cycle
                    }
                }

                if( !running )
                {
                    break;
                }

                const delay = processedAny ? 5 : pollIntervalMs;
                await new Promise<void>(( resolve ) =>
                {
                    sleepTimer = setTimeout( resolve, delay );
                });
            }
        };

        void loop();

        return {
            stop : () =>
            {
                running = false;
                if( sleepTimer !== null )
                {
                    clearTimeout( sleepTimer );
                    sleepTimer = null;
                }
            }
        };
    }
}
