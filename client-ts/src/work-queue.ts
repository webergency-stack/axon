import { AxonConnection } from './connection.js';
import { FrameFlags, StandardFrame, StandardOpcode, toBuffer } from './protocol.js';

export type WorkPublishOptions =
{
    delayMs       ?: number
    jobId         ?: string
    priority      ?: number
    everyMs       ?: number
    repeatEveryMs ?: number
    cron          ?: string
}

export type WorkPublishResult =
{
    messageId    : bigint
    deduplicated : boolean
}

export type NackOptions =
{
    maxRetries ?: number
    backoffMs  ?: number
}

export type WorkJob =
{
    queue     : string
    messageId : bigint
    payload   : Buffer
    text      : () => string
    json      : <T>() => T
    ack       : () => Promise<void>
    nack      : ( options?: NackOptions | number ) => Promise<void>
    progress  : ( pct: number, data?: any ) => Promise<void>
}

export type JobHandler = ( job: WorkJob ) => Promise<void> | void;

export class AxonWorkQueue
{
    #connection  : AxonConnection;
    #handlers    : Map<string, JobHandler> = new Map();
    #unsubscribe : (() => void) | null = null;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
        this.#listenDeliveries();
    }

    async publish
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>,
        options ?: WorkPublishOptions
    ): Promise<WorkPublishResult>
    {
        const payloadData = Buffer.isBuffer( payload )
            ? payload.toString('utf8')
            : payload;

        const bodyObj: Record<string, any> =
        {
            queue,
            payload : payloadData
        };

        options?.delayMs !== undefined && ( bodyObj[ 'delay_ms' ] = options.delayMs );
        options?.jobId !== undefined && ( bodyObj[ 'job_id' ] = options.jobId );
        options?.priority !== undefined && ( bodyObj[ 'priority' ] = options.priority );
        options?.everyMs !== undefined && ( bodyObj[ 'repeat_every_ms' ] = options.everyMs );
        options?.repeatEveryMs !== undefined && ( bodyObj[ 'repeat_every_ms' ] = options.repeatEveryMs );
        options?.cron !== undefined && ( bodyObj[ 'cron' ] = options.cron );

        const body = Buffer.from( JSON.stringify( bodyObj ));
        const resp = await this.#connection.request( StandardOpcode.Publish, body, FrameFlags.ACK_QUORUM );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Work queue publish error: ${ resp.payload.toString('utf8') }` );
        }

        const parsed = JSON.parse( resp.payload.toString('utf8') );

        return {
            messageId    : BigInt( parsed.offset ?? 0 ),
            deduplicated : Boolean( parsed.deduplicated )
        };
    }

    async publishRecurring
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>,
        options  : { everyMs?: number; cron?: string; jobId?: string; priority?: number }
    ): Promise<WorkPublishResult>
    {
        return this.publish
        (
            queue,
            payload,
            {
                everyMs  : options.everyMs,
                cron     : options.cron,
                jobId    : options.jobId,
                priority : options.priority
            }
        );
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
            throw new Error( `WorkQueue batch publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ) );

        return { count: json.count ?? payloads.length };
    }

    async ack( queue: string, messageId: bigint | number ): Promise<void>
    {
        const qBuf = Buffer.from( queue, 'utf8' );
        const body = Buffer.allocUnsafe( 2 + qBuf.length + 8 );

        body.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( body, 2 );
        body.writeBigUInt64BE( BigInt( messageId ), 2 + qBuf.length );

        const resp = await this.#connection.request( StandardOpcode.Ack, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `ACK error: ${ resp.payload.toString('utf8') }` );
        }
    }

    async nack
    (
        queue     : string,
        messageId : bigint | number,
        options  ?: NackOptions | number
    ): Promise<void>
    {
        let maxRetries = 3;
        let backoffMs: number | undefined;

        if( typeof options === 'number' )
        {
            maxRetries = options;
        }
        else if( options )
        {
            options.maxRetries !== undefined && ( maxRetries = options.maxRetries );
            options.backoffMs !== undefined && ( backoffMs = options.backoffMs );
        }

        const payloadObj: Record<string, any> =
        {
            queue,
            message_id  : Number( messageId ),
            max_retries : maxRetries
        };

        backoffMs !== undefined && ( payloadObj[ 'backoff_ms' ] = backoffMs );

        const payloadJson = Buffer.from( JSON.stringify( payloadObj ));
        const resp = await this.#connection.request( StandardOpcode.Nack, payloadJson );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `NACK error: ${ resp.payload.toString('utf8') }` );
        }
    }

    async updateProgress
    (
        queue     : string,
        messageId : bigint | number,
        progress  : number,
        data     ?: any
    ): Promise<void>
    {
        const req =
        {
            queue,
            message_id : Number( messageId ),
            progress,
            data
        };

        const payloadJson = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.JobProgress, payloadJson );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `JobProgress error: ${ resp.payload.toString('utf8') }` );
        }
    }

    async process( queue: string, handler: JobHandler ): Promise<() => void>
    {
        this.#handlers.set( queue, handler );

        // Send SUBSCRIBE frame to claim available work items
        const qBuf = Buffer.from( queue, 'utf8' );
        const body = Buffer.allocUnsafe( 4 + qBuf.length );

        body.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( body, 2 );
        body.writeUInt16BE( 0, 2 + qBuf.length );

        const resp = await this.#connection.request( StandardOpcode.Subscribe, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            this.#handlers.delete( queue );
            throw new Error( `Process subscribe error: ${ resp.payload.toString('utf8') }` );
        }

        return () =>
        {
            this.#handlers.delete( queue );
        };
    }

    #listenDeliveries(): void
    {
        if( this.#unsubscribe ){ return }

        this.#unsubscribe = this.#connection.onDeliver( async ( frame: StandardFrame ) =>
        {
            if( frame.opcode !== StandardOpcode.Deliver || frame.payload.length < 10 ){ return }

            try
            {
                const qLen = frame.payload.readUInt16BE( 0 );

                if( frame.payload.length < 2 + qLen + 8 ){ return }

                const queue = frame.payload.subarray( 2, 2 + qLen ).toString('utf8');
                const mOffset = 2 + qLen;
                const messageId = frame.payload.readBigUInt64BE( mOffset );
                const data = frame.payload.subarray( mOffset + 8 );

                const handler = this.#handlers.get( queue );

                if( !handler ){ return }

                const job: WorkJob =
                {
                    queue,
                    messageId,
                    payload  : Buffer.from( data ),
                    text     : () => data.toString('utf8'),
                    json     : <T>() => JSON.parse( data.toString('utf8') ),
                    ack      : async () => this.ack( queue, messageId ),
                    nack     : async ( opts?: NackOptions | number ) => this.nack( queue, messageId, opts ),
                    progress : async ( pct: number, pData?: any ) => this.updateProgress( queue, messageId, pct, pData )
                };

                try
                {
                    await handler( job );
                }
                catch( err )
                {
                    console.error( `[AxonWorkQueue] Job handler failed on message ${ messageId }:`, err );
                    await this.nack( queue, messageId );
                }
            }
            catch( err )
            {
                console.error( '[AxonWorkQueue] Deliver parse error:', err );
            }
        });
    }
}
