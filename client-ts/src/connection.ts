import net from 'node:net';
import 
{ 
    CompactOpcode, 
    FrameDecoder, 
    StandardFrame, 
    StandardOpcode, 
    encodeCompactFrame, 
    encodeStandardFrame 
} 
from './protocol.js';

export type ConnectionOptions =
{
    host                  ?: string
    port                  ?: number
    token                 ?: string
    subject               ?: string
    graceMs               ?: number
    resumeToken           ?: string
    heartbeatIntervalMs   ?: number
    requestTimeoutMs      ?: number
    tcpNoDelay            ?: boolean
}

export type AuthResult =
{
    sessionId    : string
    resumeToken  ?: string
    epoch        : number
    missedCount  ?: number
}

type PendingRequest =
{
    resolve  : ( frame: StandardFrame ) => void
    reject   : ( error: Error ) => void
    timer    : NodeJS.Timeout
}

export type DeliverListener = ( frame: StandardFrame ) => void;

export class AxonConnection
{
    #options          : ConnectionOptions;
    #socket           : net.Socket | null = null;
    #decoder          : FrameDecoder = new FrameDecoder();
    #pending          : Map<number, PendingRequest> = new Map();
    #deliverListeners : Set<DeliverListener> = new Set();
    #nextCorrId       = 1;
    #heartbeatTimer   : NodeJS.Timeout | null = null;
    #authResult       : AuthResult | null = null;

    constructor( options: ConnectionOptions = {} )
    {
        this.#options = {
            host                : '127.0.0.1',
            port                : 8884,
            graceMs             : 60000,
            heartbeatIntervalMs : 5000,
            requestTimeoutMs    : 10000,
            tcpNoDelay          : true,
            ...options
        };
    }

    get authResult(): AuthResult | null
    {
        return this.#authResult;
    }

    get isConnected(): boolean
    {
        return this.#socket !== null && !this.#socket.destroyed;
    }

    async connect(): Promise<AuthResult | null>
    {
        if( this.#socket && !this.#socket.destroyed )
        {
            return this.#authResult;
        }

        const socket = new net.Socket();
        this.#socket = socket;
        this.#decoder = new FrameDecoder();

        if( this.#options.tcpNoDelay )
        {
            socket.setNoDelay( true );
        }

        await new Promise<void>(( resolve, reject ) =>
        {
            const onConnect = () =>
            {
                socket.off( 'error', onError );
                resolve();
            };

            const onError = ( err: Error ) =>
            {
                socket.off( 'connect', onConnect );
                reject( err );
            };

            socket.once( 'connect', onConnect );
            socket.once( 'error', onError );

            socket.connect( this.#options.port ?? 8884, this.#options.host ?? '127.0.0.1' );
        });

        socket.on( 'data', ( chunk: Buffer ) =>
        {
            this.#onData( chunk );
        });

        socket.on( 'close', () =>
        {
            this.#cleanup();
        });

        socket.on( 'error', ( err: Error ) =>
        {
            console.error( '[AxonConnection] Socket error:', err.message );
        });

        if( this.#options.token )
        {
            const res = await this.authenticate( this.#options.token, {
                graceMs     : this.#options.graceMs,
                resumeToken : this.#options.resumeToken,
                subject     : this.#options.subject
            });

            this.#authResult = res;
        }

        this.#startHeartbeat();

        return this.#authResult;
    }

    async authenticate
    (
        token    : string,
        options  : { graceMs?: number, resumeToken?: string, subject?: string } = {}
    ): Promise<AuthResult>
    {
        const payloadObj: Record<string, any> = {
            token,
            grace_ms: options.graceMs ?? this.#options.graceMs ?? 60000
        };

        if( options.resumeToken ){ payloadObj['resume_token'] = options.resumeToken }
        if( options.subject ){ payloadObj['subject'] = options.subject }

        const payload = Buffer.from( JSON.stringify( payloadObj ));
        const resp = await this.request( StandardOpcode.Auth, payload );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Auth error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ));
        const result: AuthResult = {
            sessionId   : json.session_id,
            resumeToken : json.resume_token,
            epoch       : json.epoch,
            missedCount : json.missed_count
        };

        this.#authResult = result;
        if( result.resumeToken ){ this.#options.resumeToken = result.resumeToken }

        return result;
    }

    async request( opcode: StandardOpcode, payload: Buffer, flags = 0 ): Promise<StandardFrame>
    {
        if( !this.#socket || this.#socket.destroyed )
        {
            throw new Error( 'Axon connection is not open' );
        }

        const corrId = this.#nextCorrId++;
        const frameBuf = encodeStandardFrame( opcode, corrId, payload, flags );

        return new Promise<StandardFrame>(( resolve, reject ) =>
        {
            const timer = setTimeout(() =>
            {
                this.#pending.delete( corrId );
                reject( new Error( `Request timeout (${ this.#options.requestTimeoutMs }ms) for opcode 0x${ opcode.toString( 16 ) }` ));
            }, this.#options.requestTimeoutMs ?? 10000 );

            this.#pending.set( corrId, { resolve, reject, timer });
            this.#socket!.write( frameBuf );
        });
    }

    sendPing( urgentFlush = false ): void
    {
        if( !this.#socket || this.#socket.destroyed ){ return }

        const buf = encodeCompactFrame( CompactOpcode.Ping, urgentFlush );
        this.#socket.write( buf );
    }

    onDeliver( listener: DeliverListener ): () => void
    {
        this.#deliverListeners.add( listener );

        return () =>
        {
            this.#deliverListeners.delete( listener );
        };
    }

    async disconnect(): Promise<void>
    {
        this.#stopHeartbeat();

        if( this.#socket && !this.#socket.destroyed )
        {
            try
            {
                const frameBuf = encodeStandardFrame( StandardOpcode.Disconnect, this.#nextCorrId++, Buffer.alloc( 0 ));
                this.#socket.write( frameBuf );
            }
            catch( _ )
            {
                // Ignore write errors during disconnect
            }

            this.#socket.end();
            this.#socket.destroy();
        }

        this.#cleanup();
    }

    #onData( chunk: Buffer ): void
    {
        this.#decoder.push( chunk );

        while( true )
        {
            const decoded = this.#decoder.decode();
            if( !decoded ){ break }

            if( decoded.type === 'compact' )
            {
                if( decoded.frame.opcode === CompactOpcode.Ping )
                {
                    // Immediate prioritized PONG reply
                    if( this.#socket && !this.#socket.destroyed )
                    {
                        const pong = encodeCompactFrame( CompactOpcode.Pong, decoded.frame.urgentFlush );
                        this.#socket.write( pong );
                    }
                }
                // Compact PONG simply resets keepalive
                continue;
            }

            const frame = decoded.frame;

            // Handle Deliver push notifications (correlationId === 0)
            if( frame.opcode === StandardOpcode.Deliver || frame.correlationId === 0 )
            {
                for( const listener of this.#deliverListeners )
                {
                    try
                    {
                        listener( frame );
                    }
                    catch( err )
                    {
                        console.error( '[AxonConnection] Deliver listener error:', err );
                    }
                }

                continue;
            }

            // Pipelined RPC reply
            const pending = this.#pending.get( frame.correlationId );
            if( pending )
            {
                clearTimeout( pending.timer );
                this.#pending.delete( frame.correlationId );

                if( frame.opcode === StandardOpcode.Error )
                {
                    pending.reject( new Error( frame.payload.toString( 'utf8' )));
                }
                else
                {
                    pending.resolve( frame );
                }
            }
        }
    }

    #startHeartbeat(): void
    {
        this.#stopHeartbeat();

        const interval = this.#options.heartbeatIntervalMs ?? 5000;
        if( interval <= 0 ){ return }

        this.#heartbeatTimer = setInterval(() =>
        {
            this.sendPing( false );
        }, interval );
    }

    #stopHeartbeat(): void
    {
        if( this.#heartbeatTimer )
        {
            clearInterval( this.#heartbeatTimer );
            this.#heartbeatTimer = null;
        }
    }

    #cleanup(): void
    {
        this.#stopHeartbeat();

        for( const [ _, pending ] of this.#pending )
        {
            clearTimeout( pending.timer );
            pending.reject( new Error( 'Connection closed' ));
        }

        this.#pending.clear();
        this.#socket = null;
    }
}
