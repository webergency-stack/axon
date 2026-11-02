import { AxonConnection } from './connection.js';
import { StandardOpcode } from './protocol.js';

export type CreateQueueOptions =
{
    name             : string
    queueType        : 'pubsub' | 'single_consumer' | 'multi_consumer'
    maxMessages     ?: number
    maxBytes        ?: number
    overflowPolicy  ?: 'reject-publish' | 'drop-oldest' | 'drop-newest'
    dlq             ?: string
    storageTier     ?: 'memory' | 'disk'
}

export type ClusterStatusResult =
{
    nodeId      : number
    leader     ?: number | null
    membership  : number[]
}

export class AxonAdmin
{
    #connection: AxonConnection;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
    }

    async createQueue( options: CreateQueueOptions ): Promise<void>
    {
        const req = {
            action          : 'create_queue',
            name            : options.name,
            queue_type      : options.queueType,
            max_messages    : options.maxMessages ?? 50000,
            max_bytes       : options.maxBytes ?? 67108864,
            overflow_policy : options.overflowPolicy ?? 'reject-publish',
            dlq             : options.dlq,
            storage_tier    : options.storageTier ?? 'memory'
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `CreateQueue error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async deleteQueue( name: string ): Promise<void>
    {
        const req = {
            action : 'delete_queue',
            name
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `DeleteQueue error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async setAcl( role: string, permissions: string[], pattern: string ): Promise<void>
    {
        const req = {
            action : 'set_acl',
            role,
            permissions,
            pattern
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `SetAcl error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async deleteAcl( role: string ): Promise<void>
    {
        const req = {
            action : 'delete_acl',
            role
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `DeleteAcl error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async clusterStatus(): Promise<ClusterStatusResult>
    {
        const req = {
            action: 'cluster_status'
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `ClusterStatus error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ));
        const info = json.cluster_info;

        return {
            nodeId     : info.node_id,
            leader     : info.leader,
            membership : info.membership ?? []
        };
    }
}
