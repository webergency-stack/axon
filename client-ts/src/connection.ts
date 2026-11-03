import net from 'node:net';
import tls from 'node:tls';
import 
{ 
    Capabilities,
    CompactOpcode, 
    FrameDecoder, 
    HandshakeRequest,
    HandshakeResponse,
    StandardFrame, 
    StandardOpcode, 
    encodeCompactFrame, 
    encodeStandardFrame 
} 
from './protocol.js';

export type TlsClientOptions =
{
    ca                 ?: string | Buffer | Array<string | Buffer>
    cert               ?: string | Buffer
    key                ?: string | Buffer
    rejectUnauthorized ?: boolean
    servername         ?: string
}

export type ConnectionOptions =
{
    host                ?: string
    port                ?: number
    token               ?: string
    tenantId            ?: string
    subject             ?: string
    graceMs             ?: number
    resumeToken         ?: string
    heartbeatIntervalMs ?: number
    requestTimeoutMs    ?: number
    tcpNoDelay          ?: boolean
    transport           ?: 'tcp' | 'ws'
    wsUrl               ?: string
    tls                 ?: boolean | TlsClientOptions
}

export type AuthResult =
{
    sessionId    : string
    resumeToken ?: string
    epoch        : number
    missedCount ?: number
}

type PendingRequest =
{
    resolve : ( frame: StandardFrame ) => void
    reject  : ( error: Error ) => void
    timer   : NodeJS.Timeout
}

export type DeliverListener = ( frame: StandardFrame ) => void;

export class AxonConnection
{
    #options          : ConnectionOptions;
    #socket           : net.Socket | null = null;
    #ws               : any = null;
    #decoder          : FrameDecoder = new FrameDecoder();
    #pending          : Map<number, PendingRequest> = new Map();
    #deliverListeners : Set<DeliverListener> = new Set();
    #nextCorrId       = 1;
    #heartbeatTimer   : NodeJS.Timeout | null = null;
    #authResult       : AuthResult | null = null;
    #handshakeResult  : HandshakeResponse | null = null;

    constructor( options: ConnectionOptions = {} )
    {
        this.#options =
        {
            host                : '127.0.0.1',
            port                : 8884,
            graceMs             : 60000,
            heartbeatIntervalMs : 5000,
            requestTimeoutMs    : 10000,
            tcpNoDelay          : true,
            transport           : 'tcp',
            ...options
        };
    }

    get authResult(): AuthResult | null
    {
        return this.#authResult;
    }

    get handshakeResult(): HandshakeResponse | null
    {
        return this.#handshakeResult;
    }

    get isConnected(): boolean
    {
        if( this.#ws ){ return this.#ws.readyState === 1 }

        return this.#socket !== null && !this.#socket.destroyed;
    }

    async connect(): Promise<AuthResult | null>
    {
        if( this.isConnected ){ return this.#authResult }

        this.#decoder = new FrameDecoder();

        if( this.#options.transport === 'ws' || this.#options.port === 8885 )
        {
            await this.#connectWebSocket();
        }
        else
        {
            await this.#connectTcp();
        }

        await this.#handshake();

        if( this.#options.token )
        {
            await this.#authenticate();
        }

        this.#startHeartbeat();

        return this.#authResult;
    }

    async #handshake(): Promise<void>
    {
        const req: HandshakeRequest =
        {
            client_name          : '@webergency/axon-client',
            client_version       : '0.1.0',
            min_protocol_version : 1,
            max_protocol_version : 1,
            capabilities         : Capabilities.MICRO_BATCH | Capabilities.BINARY_STREAM | Capabilities.COMPACT_PING
        };

        try
        {
            const body = Buffer.from( JSON.stringify( req ));
            const resp = await this.request( StandardOpcode.Handshake, body );

            if( resp.opcode === StandardOpcode.HandshakeOk )
            {
                const parsed: HandshakeResponse = JSON.parse( resp.payload.toString('utf8') );
                this.#handshakeResult = parsed;

                if( parsed.deprecation_warnings && parsed.deprecation_warnings.length > 0 )
                {
                    for( const w of parsed.deprecation_warnings )
                    {
                        console.warn( `[AxonClient Warning] ${ w }` );
                    }
                }
            }
        }
        catch( _err )
        {
            // Gracefully ignore on legacy v1 brokers without Handshake support
        }
    }

    async #connectWebSocket(): Promise<void>
    {
        const wsUrl = this.#options.wsUrl ?? `ws://${ this.#options.host ?? '127.0.0.1' }:${ this.#options.port ?? 8885 }`;
        const WSClass = ( globalThis as any ).WebSocket;

        if( !WSClass )
        {
            throw new Error( 'WebSocket is not supported in this runtime environment.' );
        }

        const ws = new WSClass( wsUrl );
        this.#ws = ws;

        await new Promise<void>(( resolve, reject ) =>
        {
            const onOpen = () =>
            {
                ws.removeEventListener( 'error', onError );
                resolve();
            };

            const onError = ( ev: any ) =>
            {
                ws.removeEventListener( 'open', onOpen );
                reject( new Error( `WebSocket connection to ${ wsUrl } failed: ${ ev.message ?? 'error' }` ));
            };

            ws.addEventListener( 'open', onOpen, { once: true });
            ws.addEventListener( 'error', onError, { once: true });
        });

        ws.addEventListener( 'message', async ( ev: any ) =>
        {
            let buf: Buffer;

            if( ev.data instanceof ArrayBuffer )
            {
                buf = Buffer.from( ev.data );
            }
            else if( Buffer.isBuffer( ev.data ))
            {
                buf = ev.data;
            }
            else if( typeof ev.data === 'string' )
            {
                buf = Buffer.from( ev.data, 'utf8' );
            }
            else if( ev.data?.arrayBuffer )
            {
                const ab = await ev.data.arrayBuffer();
                buf = Buffer.from( ab );
            }
            else
            {
                return;
            }

            this.#onData( buf );
        });

        ws.addEventListener( 'close', () =>
        {
            this.#cleanup();
        });
    }

    async #connectTcp(): Promise<void>
    {
        let socket: net.Socket;

        if( this.#options.tls )
        {
            const tlsOptions: tls.ConnectionOptions = typeof this.#options.tls === 'object'
                ? { ...this.#options.tls }
                : {};

            tlsOptions.host = this.#options.host ?? '127.0.0.1';
            tlsOptions.port = this.#options.port ?? 8884;

            if( !tlsOptions.servername && tlsOptions.host !== '127.0.0.1' )
            {
                tlsOptions.servername = tlsOptions.host;
            }

            socket = tls.connect( tlsOptions );
        }
        else
        {
            socket = new net.Socket();
        }

        this.#socket = socket;
        this.#options.tcpNoDelay && socket.setNoDelay( true );

        await new Promise<void>(( resolve, reject ) =>
        {
            const connectEvent = this.#options.tls ? 'secureConnect' : 'connect';

            const onConnect = () =>
            {
                socket.off( 'error', onError );
                resolve();
            };

            const onError = ( err: Error ) =>
            {
                socket.off( connectEvent, onConnect );
                reject( err );
            };

            socket.once( connectEvent, onConnect );
            socket.once( 'error', onError );

            if( !this.#options.tls )
            {
                socket.connect( this.#options.port ?? 8884, this.#options.host ?? '127.0.0.1' );
            }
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
    }

    #write( buf: Buffer ): void
    {
        if( this.#ws )
        {
            this.#ws.send( buf );
        }
        else if( this.#socket && !this.#socket.destroyed )
        {
            this.#socket.write( buf );
        }
    }

    async #authenticate(): Promise<void>
    {
        const authPayload: Record<string, any> =
        {
            token    : this.#options.token,
            grace_ms : this.#options.graceMs
        };

        this.#options.tenantId && ( authPayload[ 'tenant_id' ] = this.#options.tenantId );
        this.#options.subject && ( authPayload[ 'subject' ] = this.#options.subject );
        this.#options.resumeToken && ( authPayload[ 'resume_token' ] = this.#options.resumeToken );

        const body = Buffer.from( JSON.stringify( authPayload ));
        const resp = await this.request( StandardOpcode.Auth, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            const errMsg = resp.payload.toString('utf8');
            throw new Error( `Axon authentication failed: ${ errMsg }` );
        }

        try
        {
            const parsed = JSON.parse( resp.payload.toString('utf8') );
            this.#authResult =
            {
                sessionId   : parsed.session_id,
                resumeToken : parsed.resume_token,
                epoch       : parsed.epoch ?? 1,
                missedCount : parsed.missed_count ?? 0
            };
        }
        catch( _ )
        {
            this.#authResult =
            {
                sessionId : this.#options.subject ?? 'anon',
                epoch     : 1
            };
        }
    }

    async request
    (
        opcode    : StandardOpcode,
        payload   : Buffer = Buffer.alloc( 0 ),
        flags     = 0,
        timeoutMs = this.#options.requestTimeoutMs ?? 10000
    ): Promise<StandardFrame>
    {
        if( !this.isConnected )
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
                reject( new Error( `Request timeout waiting for response to opcode 0x${ opcode.toString(16) } (corrId: ${ corrId })` ));
            }, timeoutMs );

            this.#pending.set( corrId, { resolve, reject, timer });
            this.#write( frameBuf );
        });
    }

    sendPing( urgentFlush = false ): void
    {
        if( !this.isConnected ){ return }

        const buf = encodeCompactFrame( CompactOpcode.Ping, urgentFlush );
        this.#write( buf );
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

        if( this.isConnected )
        {
            try
            {
                const frameBuf = encodeStandardFrame( StandardOpcode.Disconnect, this.#nextCorrId++, Buffer.alloc( 0 ));
                this.#write( frameBuf );
            }
            catch( _ )
            {
                // Ignore write errors during disconnect
            }

            if( this.#socket )
            {
                this.#socket.end();
                this.#socket.destroy();
            }

            if( this.#ws )
            {
                try
                {
                    this.#ws.close();
                }
                catch( _ )
                {
                    // Ignore close errors
                }
            }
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
                if( decoded.frame.opcode === CompactOpcode.Ping && this.isConnected )
                {
                    const pong = encodeCompactFrame( CompactOpcode.Pong, decoded.frame.urgentFlush );
                    this.#write( pong );
                }

                continue;
            }

            const frame = decoded.frame;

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

            const pending = this.#pending.get( frame.correlationId );

            if( pending )
            {
                clearTimeout( pending.timer );
                this.#pending.delete( frame.correlationId );
                pending.resolve( frame );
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
        this.#socket = null;
        this.#ws = null;
        this.#authResult = null;

        for( const [ id, req ] of this.#pending )
        {
            clearTimeout( req.timer );
            req.reject( new Error( `Connection closed while request ${ id } was in-flight` ));
        }

        this.#pending.clear();
    }
}
