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

export type TenantQuotas =
{
    maxQueues                 ?: number
    maxStorageBytes           ?: number
    maxPublishRateBytesPerSec ?: number
    maxConnections            ?: number
    maxInflightLeases         ?: number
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

    async setAcl( role: string, permissions: string[], pattern: string, tenantId = '*' ): Promise<void>
    {
        const req = {
            action    : 'set_acl',
            tenant_id : tenantId,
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

    async deleteTenantAcl( tenantId: string ): Promise<void>
    {
        const req = {
            action    : 'delete_tenant_acl',
            tenant_id : tenantId
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `DeleteTenantAcl error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async setTenantQuotas( tenantId: string, quotas: TenantQuotas ): Promise<void>
    {
        const req = {
            action    : 'set_tenant_quotas',
            tenant_id : tenantId,
            quotas    : {
                max_queues                     : quotas.maxQueues ?? 1000,
                max_storage_bytes              : quotas.maxStorageBytes ?? 1073741824,
                max_publish_rate_bytes_per_sec : quotas.maxPublishRateBytesPerSec ?? 10485760,
                max_connections                : quotas.maxConnections ?? 1000,
                max_inflight_leases            : quotas.maxInflightLeases ?? 500
            }
        };

        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `SetTenantQuotas error: ${ resp.payload.toString( 'utf8' ) }` );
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
