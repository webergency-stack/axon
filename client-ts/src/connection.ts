import crypto from 'node:crypto';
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
    aegisToken          ?: string
    apiKey              ?: string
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
    offlineQueue        ?: boolean
    maxOfflineQueueSize ?: number
}

export type ParsedAxonApiKey =
{
    environment  : string
    service      : string
    keyId        : string
    publicKeyHex : string
}

export type ApiKeyAuthChallenge =
{
    key_id    : string
    timestamp : number
    nonce     : string
    signature : string
}

const ED25519_PKCS8_PREFIX = Buffer.from( '302e020100300506032b657004220420', 'hex' );
const BASE36_MAX_U256 = ( 1n << 256n ) - 1n;
const VALID_API_KEY_ENVIRONMENTS = new Set([ 'live', 'sandbox', 'test' ]);
const VALID_API_KEY_SERVICES = new Set([ 'axon', 'aether', 'atropos', 'argus' ]);
const KEY_ID_REGEX = /^[0-9a-z]{8}$/;
const BASE36_LOWER_REGEX = /^[0-9a-z]{1,50}$/;

function decodeBase36U256( s: string ): Buffer
{
    if( !BASE36_LOWER_REGEX.test( s ))
    {
        throw new Error( 'API key secret must be 1..50 lowercase base36 chars' );
    }

    let val = 0n;

    for( let i = 0; i < s.length; i++ )
    {
        const code = s.charCodeAt( i );
        const digit = code <= 57 ? BigInt( code - 48 ) : BigInt( code - 87 );
        val = val * 36n + digit;
    }

    if( val > BASE36_MAX_U256 )
    {
        throw new Error( 'API key secret overflows 256 bits' );
    }

    const hex = val.toString(16).padStart( 64, '0' );

    return Buffer.from( hex, 'hex' );
}

function parseApiKeyInternal( rawKey: string )
{
    const parts = rawKey.trim().split( '_' );

    if( parts.length !== 5 || parts[ 0 ] !== 'sk' )
    {
        throw new Error( 'API key must have format sk_<environment>_<service>_<key_id>_<secret>' );
    }

    const environment = parts[ 1 ];
    const service = parts[ 2 ];
    const keyId = parts[ 3 ];
    const secretB36 = parts[ 4 ];

    if( !VALID_API_KEY_ENVIRONMENTS.has( environment ))
    {
        throw new Error( `Unsupported API key environment '${ environment }'` );
    }

    if( !VALID_API_KEY_SERVICES.has( service ))
    {
        throw new Error( `Unsupported API key service '${ service }'` );
    }

    if( !KEY_ID_REGEX.test( keyId ))
    {
        throw new Error( 'API key_id must be 8 lowercase base36 chars' );
    }

    const seed = decodeBase36U256( secretB36 );
    const pkcs8 = Buffer.concat([ ED25519_PKCS8_PREFIX, seed ]);
    const privKey = crypto.createPrivateKey({ key: pkcs8, format: 'der', type: 'pkcs8' });
    const spki = crypto.createPublicKey( privKey ).export({ format: 'der', type: 'spki' });
    const publicKeyHex = Buffer.from( spki ).subarray( -32 ).toString('hex');

    return {
        environment,
        service,
        keyId,
        publicKeyHex,
        privKey
    };
}

export function parseAxonApiKey( rawKey: string ): ParsedAxonApiKey
{
    const parsed = parseApiKeyInternal( rawKey );

    return {
        environment  : parsed.environment,
        service      : parsed.service,
        keyId        : parsed.keyId,
        publicKeyHex : parsed.publicKeyHex
    };
}

export function signApiKeyChallenge( rawKey: string, timestamp: number, nonce: string ): ApiKeyAuthChallenge
{
    const parsed = parseApiKeyInternal( rawKey );
    const canonical = `${ parsed.keyId }:${ timestamp }:${ nonce }`;
    const sig = crypto.sign( null, Buffer.from( canonical, 'utf8' ), parsed.privKey ).toString('hex');

    return {
        key_id    : parsed.keyId,
        timestamp,
        nonce,
        signature : sig
    };
}

export function createApiKeyChallenge( rawKey: string ): ApiKeyAuthChallenge
{
    const timestamp = Date.now();
    const nonce = crypto.randomBytes( 16 ).toString('hex');

    return signApiKeyChallenge( rawKey, timestamp, nonce );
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

interface QueuedRequest
{
    opcode    : StandardOpcode
    payload   : Buffer
    flags     : number
    timeoutMs : number
    resolve   : ( frame: StandardFrame ) => void
    reject    : ( error: Error ) => void
}

export class AxonConnection
{
    #options          : ConnectionOptions;
    #socket           : net.Socket | null = null;
    #ws               : any = null;
    #decoder          : FrameDecoder = new FrameDecoder();
    #pending          : Map<number, PendingRequest> = new Map();
    #offlineQueue     : QueuedRequest[] = [];
    #deliverListeners : Set<DeliverListener> = new Set();
    #nextCorrId       = 1;
    #heartbeatTimer   : NodeJS.Timeout | null = null;
    #authResult       : AuthResult | null = null;
    #handshakeResult  : HandshakeResponse | null = null;
    #isConnecting     = false;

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
            offlineQueue        : true,
            maxOfflineQueueSize : 10000,
            ...options
        };
    }

    get offlineQueueLength(): number
    {
        return this.#offlineQueue.length;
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

        this.#isConnecting = true;
        try
        {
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

            if( this.#options.apiKey || this.#options.aegisToken || this.#options.token )
            {
                await this.#authenticate();
            }

            this.#startHeartbeat();
            this.#flushOfflineQueue();

            return this.#authResult;
        }
        finally
        {
            this.#isConnecting = false;
        }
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
        const rawApiKey = this.#options.apiKey
            ?? ( this.#options.token?.startsWith( 'sk_' ) ? this.#options.token : undefined );
        const aegisToken = this.#options.aegisToken
            ?? ( this.#options.token?.startsWith( 'aegis_' ) ? this.#options.token : undefined );

        const authPayload: Record<string, any> =
        {
            grace_ms : this.#options.graceMs
        };

        if( rawApiKey )
        {
            const challenge = createApiKeyChallenge( rawApiKey );
            authPayload[ 'key_id' ] = challenge.key_id;
            authPayload[ 'timestamp' ] = challenge.timestamp;
            authPayload[ 'nonce' ] = challenge.nonce;
            authPayload[ 'signature' ] = challenge.signature;
        }
        else if( aegisToken )
        {
            authPayload[ 'token' ] = aegisToken;
        }
        else
        {
            authPayload[ 'token' ] = this.#options.token;
        }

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
        const isOffline = !this.isConnected;

        if( isOffline )
        {
            if( this.#options.offlineQueue )
            {
                const maxQueue = this.#options.maxOfflineQueueSize ?? 10000;
                if( this.#offlineQueue.length >= maxQueue )
                {
                    throw new Error( `Axon offline queue limit exceeded (max: ${ maxQueue })` );
                }

                return new Promise<StandardFrame>(( resolve, reject ) =>
                {
                    this.#offlineQueue.push({
                        opcode,
                        payload,
                        flags,
                        timeoutMs,
                        resolve,
                        reject
                    });
                });
            }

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

    #flushOfflineQueue(): void
    {
        if( this.#offlineQueue.length === 0 || !this.isConnected ){ return }

        const queue = this.#offlineQueue;
        this.#offlineQueue = [];

        for( const req of queue )
        {
            this.request( req.opcode, req.payload, req.flags, req.timeoutMs )
                .then( req.resolve, req.reject );
        }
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

        for( const req of this.#offlineQueue )
        {
            req.reject( new Error( 'Axon connection was closed while request was queued offline' ));
        }
        this.#offlineQueue = [];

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
