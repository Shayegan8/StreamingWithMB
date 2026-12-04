import net, { connect } from 'net'
import crypto from 'crypto'
import { exit } from 'process'
import { Redis } from 'ioredis'
import PQueue from 'p-queue'
import config from "../config.json" with {type: 'json'}
import { S3Client as S3Light } from '@bradenmacdonald/s3-lite-client'
import { DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import http from 'http'
import { buildQueryString } from '@smithy/querystring-builder'
import { Impit } from 'impit'
import { Readable } from 'stream'
import { HttpResponse } from '@smithy/protocol-http'
import tls from 'node:tls'
const origFetch = globalThis.fetch

async function toBytes(body: unknown): Promise<Uint8Array | string | undefined> {
    if (body == null) return undefined
    if (typeof body === 'string') return body
    if (body instanceof Uint8Array) return body
    if (body instanceof ArrayBuffer) return new Uint8Array(body)
    if (typeof Blob !== 'undefined' && body instanceof Blob) {
        return new Uint8Array(await body.arrayBuffer())
    }
    if (body instanceof URLSearchParams) return body.toString()
    // Node Readable stream or Web ReadableStream
    if (typeof (body as any).getReader === 'function') {
        return new Uint8Array(await new Response(body as ReadableStream).arrayBuffer())
    }
    if (typeof (body as any)[Symbol.asyncIterator] === 'function') {
        const chunks: Buffer[] = []
        for await (const chunk of body as AsyncIterable<Uint8Array>)
            chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
        return Buffer.concat(chunks)
    }
    throw new Error(`Unsupported body type: ${Object.prototype.toString.call(body)}`)
}

globalThis.fetch = (async (input: any, init: any = {}) => {
    const isReq = input instanceof Request
    const url = isReq ? input.url : typeof input === 'string' ? input : String(input)

    if (!url.includes('s3.lexoya.com'))
        return origFetch(input, init)

    const method = init.method ?? (isReq ? input.method : 'GET')

    const headers: Record<string, string> = {}
    const srcHeaders = init.headers ?? (isReq ? input.headers : undefined)
    if (srcHeaders) {
        const entries = srcHeaders instanceof Headers ? srcHeaders.entries() : Object.entries(srcHeaders)
        for (const [k, v] of entries) headers[k] = v as string
    }

    const rawBody = init.body !== undefined ? init.body : isReq ? input.body : undefined
    const bodyBytes = rawBody != null
        ? await toBytes(rawBody)
        : isReq && method !== 'GET' && method !== 'HEAD'
            ? await toBytes(await input.arrayBuffer())
            : undefined

    // Remove whatever length header the caller set, then set the REAL one
    // from the bytes we're actually about to send — never just delete it.
    for (const k of Object.keys(headers)) {
        if (k.toLowerCase() === 'content-length') delete headers[k]
    }

    let plainBody: Uint8Array | string | undefined = bodyBytes
    if (bodyBytes instanceof Uint8Array && !(bodyBytes instanceof ArrayBuffer)) {
        // Strip Buffer's prototype, hand impit a bare Uint8Array over the same memory
        plainBody = new Uint8Array(bodyBytes.buffer, bodyBytes.byteOffset, bodyBytes.byteLength)
    }

    try {
        console.log('S3 PUT ATTEMPT', method, url, {
            headers, // no content-length here now
            bodyLen: typeof plainBody === 'string' ? Buffer.byteLength(plainBody) : plainBody?.length,
        })

        const res = await impit.fetch(url, { method, headers, body: plainBody as any })
        if (!res.ok)
            console.error(`${typeof bodyBytes === 'string' ? Buffer.byteLength(bodyBytes) : bodyBytes?.length} S3 FETCH FAILED`, method, url, res.status, await res.clone().text())
        return res
    } catch (err) {
        console.error('S3 FETCH THREW', method, url, err)
        throw err
    }
}) as typeof fetch

const origConnect = tls.connect;
(tls as any).connect = function (this: any, ...args: any[]) {
    const opts = typeof args[0] === 'object' ? args[0] : (args[1] ?? {})
    const host = String(opts.servername ?? opts.host ?? '')
    if (host.includes('lexoya'))
        console.log('NODE TLS CONNECT →', host, '\n', new Error().stack)
    return origConnect.apply(this, args as any)
}

const mode = config.mode
const impit = new Impit({ browser: 'chrome' })

class ImpitHandler {
    metadata = { handlerProtocol: 'http/1.1' }

    async handle(request: any): Promise<{ response: HttpResponse }> {
        const { protocol, hostname, port, path, query, method, headers, body } = request

        // Use the SDK's own query builder so the encoding matches what it signed
        const qs = buildQueryString(query ?? {})
        const url = `${protocol}//${hostname}${port ? `:${port}` : ''}${path}${qs ? `?${qs}` : ''}`

        // Keep only the headers that were signed (plus Authorization), so SDK-only
        // headers like user-agent don't leak. Let impit set Host/Content-Length/etc.
        const signedList: string[] = (headers.authorization?.match(/SignedHeaders=([^,]+)/)?.[1] ?? '').split(';')
        const out: Record<string, string> = {}
        for (const [k, v] of Object.entries<string>(headers)) {
            const lk = k.toLowerCase()
            if (lk === 'host' || lk === 'content-length') continue
            if (lk === 'authorization' || signedList.includes(lk)) out[k] = v
        }

        // Body can be string, Uint8Array or a stream
        let payload: string | Uint8Array | undefined = body
        if (body && typeof body !== 'string' && !(body instanceof Uint8Array))
            payload = Buffer.concat(await Readable.from(body).toArray())
        
        console.log('S3 PUT ATTEMPT', method, url, {
            headers,
            bodyLen: typeof body === 'string' ? Buffer.byteLength(body) : body?.length,
        })
        const res = await impit.fetch(url, { method, headers: out, body: payload as any })
        console.log('IMPIT HANDLER CALLED', request.method, request.path)
        const respHeaders: Record<string, string> = {}
        res.headers.forEach((v: string, k: string) => (respHeaders[k] = v))
        const buf = Buffer.from(await res.arrayBuffer())

        return {
            response: new HttpResponse({
                statusCode: res.status,
                reason: res.statusText,
                headers: respHeaders,
                body: Readable.from(buf),
            }),
        }
    }

    updateHttpClientConfig() { }
    httpHandlerConfigs() { return {} }
}
const sclient = new S3Light({
    endPoint: config.endpointUrl,
    region: config.zone,
    accessKey: config.accessKey,
    bucket: config.bucket,
    pathStyle: config.pathstyle,
    secretKey: config.secretKey
})

const justForDelete = new S3Client({
    region: config.zone,
    endpoint: config.endpointUrl,
    credentials: {
        accessKeyId: config.accessKey,
        secretAccessKey: config.secretKey,
    },
    requestHandler: new ImpitHandler(),
    retryMode: 'adaptive',
    maxAttempts: 8,
    forcePathStyle: config.pathstyle
})

const s3g = new S3Client({
    region: config.zone,
    endpoint: config.endpointUrl,
    credentials: {
        accessKeyId: config.accessKey,
        secretAccessKey: config.secretKey,
    },
    requestHandler: new ImpitHandler(),
    retryMode: 'adaptive',
    maxAttempts: 8,
    forcePathStyle: config.pathstyle
})

if (config.delete && mode == "s3") {
    const pq = new PQueue({ concurrency: 1 })
    setInterval(async () => {
        await pq.add(async () => {
            try {
                if (config.minimalClient) {
                    const ls = await Array.fromAsync(sclient.listObjects({ prefix: `dead/` }), (entry) => entry.key.split('/')![1]!)
                    const ls2 = await Array.fromAsync(sclient.listObjects({ prefix: `informs/` }), (entry) => entry.key)
                    await Promise.all(ls2.map(async (k) => await sclient.deleteObject(k)))
                    logger("hmm")
                    if (!ls.length) {
                        logger(`Nothing to delete`, "info")
                        return
                    } else
                        logger(`Letsadw collect some garbage`, "info")
                    await Promise.all(ls.map(async key => {
                        const lsAppServer = await Array.fromAsync(sclient.listObjects({ prefix: `appserver,${key}/` }), (entry) => entry.key.split('/')![1]!)
                        await Promise.all(lsAppServer.map(async appServerSeq =>
                            await sclient.deleteObject(`appserver,${key}/${appServerSeq}`)))
                        const lsProxy = await Array.fromAsync(sclient.listObjects({ prefix: `proxy,${key}/` }), (entry) => entry.key.split('/')![1]!)
                        await Promise.all(lsProxy.map(async proxySeq =>
                            await sclient.deleteObject(`proxy,${key}/${proxySeq}`)))
                        const lsProxyBand = await Array.fromAsync(sclient.listObjects({ prefix: `proxyband,${key}/` }), (entry) => entry.key.split('/')![1]!)
                        await Promise.all(lsProxyBand.map(async proxyBandSeq =>
                            await sclient.deleteObject(`proxyband,${key}/${proxyBandSeq}`)))
                        await sclient.deleteObject(`dead/${key}`)
                    }))
                } else {
                    const ls = await justForDelete.send(new ListObjectsV2Command({
                        Bucket: bucketName,
                        Prefix: `dead/`,
                    }))
                    if (!ls.Contents?.length) {
                        logger(`Nothing to delete`, "info")
                        return
                    } else {
                        logger("Lets delete", "info")
                    }
                    const ls2 = await justForDelete.send(new ListObjectsV2Command({
                        Bucket: bucketName,
                        Prefix: `informs/`,
                    }))
                    const informsContents = ls2.Contents?.map(key => ({ Key: key.Key! }))
                    try {
                        if (informsContents && informsContents.length > 0)
                            if (!config.deleteManual)
                                await justForDelete.send(
                                    new DeleteObjectsCommand({
                                        Bucket: bucketName,
                                        Delete: {
                                            Objects: informsContents
                                        },
                                    })
                                )
                            else
                                Promise.all(informsContents.map(async (key) => {
                                    await justForDelete.send(new DeleteObjectCommand({
                                        Bucket: bucketName,
                                        Key: key.Key
                                    }))
                                }))
                    } catch (e) {
                        logger("Failed to delete with DeleteObjectsCommand", "info")
                        logger(e as any)
                    }
                    await Promise.all(ls.Contents.map(async (_obj) => justForDelete.send))
                    await Promise.all(ls.Contents.map((async (_objectUUID) => {
                        logger(`In promise ${_objectUUID.Key} and apps`)
                        const deadUUID = _objectUUID.Key?.split('/')![1]!
                        const lsAppServer = await justForDelete.send(new ListObjectsV2Command({
                            Bucket: bucketName,
                            Prefix: `appserver,${deadUUID}/`,
                        }))
                        logger(`${lsAppServer.Contents}`)
                        const lsProxy = await justForDelete.send(new ListObjectsV2Command({
                            Bucket: bucketName,
                            Prefix: `proxy,${deadUUID}/`,
                        }))
                        const lsProxyBand = await justForDelete.send(new ListObjectsV2Command({
                            Bucket: bucketName,
                            Prefix: `proxyband,${deadUUID}/`,
                        }))
                        const appServerContents = lsAppServer.Contents?.map(key => ({ Key: key.Key! }))
                        const proxyContents = lsProxy.Contents?.map(key => ({ Key: key.Key! }))
                        const proxyBandContents = lsProxyBand.Contents?.map(key => ({ Key: key.Key! }))
                        try {
                            logger(`heeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeey ${proxyBandContents?.length}, ${proxyBandContents}`)
                            if (proxyBandContents && proxyBandContents.length > 0)
                                if (!config.deleteManual) {
                                    logger("Deleting all these shits")
                                    console.log(proxyBandContents)
                                    await justForDelete.send(
                                        new DeleteObjectsCommand({
                                            Bucket: bucketName,
                                            Delete: {
                                                Objects: proxyBandContents
                                            },
                                        })
                                    )
                                    logger("Delete done")
                                }
                                else
                                    await Promise.all(proxyBandContents.map(async (key) => {
                                        await justForDelete.send(new DeleteObjectCommand({
                                            Bucket: bucketName,
                                            Key: key.Key
                                        }))
                                    }))
                            logger(`app ${appServerContents?.length} ${appServerContents}`)
                            if (appServerContents && appServerContents.length > 0)
                                if (!config.deleteManual)
                                    await justForDelete.send(
                                        new DeleteObjectsCommand({
                                            Bucket: bucketName,
                                            Delete: {
                                                Objects: appServerContents
                                            },
                                        })
                                    )
                                else
                                    await Promise.all(appServerContents.map(async (key) => {
                                        await justForDelete.send(new DeleteObjectCommand({
                                            Bucket: bucketName,
                                            Key: key.Key
                                        }))
                                    }))
                            logger(`proxy ${proxyContents?.length} ${proxyContents}`)
                            if (proxyContents && proxyContents.length > 0)
                                if (!config.deleteManual)
                                    await justForDelete.send(
                                        new DeleteObjectsCommand({
                                            Bucket: bucketName,
                                            Delete: {
                                                Objects: proxyContents
                                            },
                                        })
                                    )
                                else
                                    await Promise.all(proxyContents.map(async (key) => {
                                        await justForDelete.send(new DeleteObjectCommand({
                                            Bucket: bucketName,
                                            Key: key.Key
                                        }))
                                    }))
                            await justForDelete.send(new DeleteObjectCommand({
                                Bucket: bucketName,
                                Key: _objectUUID.Key
                            }))

                        } catch (e) {
                            logger("Failed to delete with DeleteObjectsCommand" + e as any)
                        }
                    })))
                }
            } catch (e) {
                logger(`failed to delete ${e}`, "error")
            }
        })
    }, 2000)
}

const bucketName = config.bucket

let conn: Redis | null
if (mode == "redis") {
    if (config.tls == "") {
        conn = new Redis(config.connstring, {
            maxRetriesPerRequest: null,
            keepAlive: 10000
        })
    } else {
        conn = new Redis(config.connstring, {
            maxRetriesPerRequest: null,
            keepAlive: 10000,
            tls: { servername: config.tls }
        })
    }
}

if (mode == "redis") {
    let intervQ = new PQueue({ concurrency: 1 })
    let time = crypto.randomInt(60000) % 30000 + 30001
    let newConn: Redis | null
    logger("Time: " + time)
    setInterval(async () => {
        logger("ATTENTION! PRE CREATING CONNECTION")
        intervQ.add(async () => {
            logger("WITHIN THE BLOCK")
            if (config.tls == "")
                newConn = new Redis(config.connstring, {
                    maxRetriesPerRequest: null,
                    keepAlive: 10000
                })
            else
                newConn = new Redis(config.connstring, {
                    maxRetriesPerRequest: null,
                    keepAlive: 10000,
                    tls: { servername: config.tls }
                })
            if (newConn.status != "ready")
                await newConn.ping()
            logger("DOOne?")
        })
    }, time - 3000)
    setInterval(async () => {
        logger("ATTENTION! QUITING AND ASSIGNMENT")
        intervQ.add(() => {
            logger("WITHIN BLOCK 2")
            conn?.quit()
            if (config.tls == "")
                conn = new Redis(config.connstring, {
                    maxRetriesPerRequest: null,
                    keepAlive: 10000
                })
            else
                conn = new Redis(config.connstring, {
                    maxRetriesPerRequest: null,
                    keepAlive: 10000,
                    tls: { servername: config.tls }
                })
        })
        time = crypto.randomInt(60000) % 30000 + 30001
    }, time)
}

async function getConn() {
    try {
        if (conn?.status == "ready")
            return conn
        const connB = await new Promise<any>((resolve) => {
            conn!.on('ready', () => resolve(false))
            conn!.on('error', (e) => resolve(e))
        })
        if (connB) {
            logger("Connectivity issue", "error")
            console.log(connB as any)
            exit(1)
        }
        return conn
    } catch (e) {
        logger("Null problem retrying", "error")
        await new Promise((resolve) => setTimeout(resolve))
        return getConn()
    }
}


if (mode == "redis" && config.pingAllT)
    try {
        await redisOp((c) => c!.ping())
    } catch (e) {
        logger(`conn ping error: ${e}`, "error")
    }


function logger(param: string, type?: string) {
    if (!config.logger)
        return
    const date = new Date(Date.now())
    console.log(type == "info" ? `[\x1b[33mINFO\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}`
        : (type == "error" ? `[\x1b[31mERR\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}` : param))
}

const symmetricKey = Buffer.from(config.symmetricKey, "hex")

async function redisOp<T>(fn: (c: Redis | null) => Promise<T>): Promise<T> {
    let lastErr: unknown
    for (let i = 0; i < 6; i++) {
        try {
            const c = await getConn()
            return await fn(c)
        } catch (e: any) {
            if (e?.message === 'Connection is closed.' || e?.code === 'NR_CLOSED') {
                lastErr = e
                await new Promise(r => setTimeout(r, 100 * (i + 1)))
                continue
            }
            throw e
        }
    }
    throw lastErr
}

const popperBuffer = async (key: string, connectionID: string, abrt: AbortController) => {
    let delay = 20
    for (let i = 0; i < 200; i++) {
        try {
            if (abrt.signal.aborted) {
                if (config.minimalClient)
                    sclient.putObject(`dead/${connectionID}`, "0")
                else
                    s3g.send(new PutObjectCommand({
                        Bucket: bucketName,
                        Key: `dead/${connectionID}`,
                        ACL: 'private',
                        Body: "0",
                    }))
                break
            }
            let bod: Uint8Array<ArrayBufferLike>
            if (config.minimalClient) {
                const data = await sclient.getObject(key)
                bod = new Uint8Array(await data.arrayBuffer())
            } else {
                const data = await s3g.send(new GetObjectCommand({ Bucket: bucketName, Key: key }))
                bod = await data.Body!.transformToByteArray()
            }
            const extractIv = bod.subarray(0, 12)
            const tag = bod.subarray(12, 28)
            const encryptedChunk = bod.subarray(28)
            const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
            decipher.setAuthTag(tag)
            const decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
            const realMsg = decryptedChunk.subarray(10)
            if (!Buffer.from('end', 'binary').compare(realMsg)) {
                abrt.abort()
                if (config.minimalClient)
                    sclient.putObject(`dead/${connectionID}`, "0")
                else
                    s3g.send(new PutObjectCommand({
                        Bucket: bucketName,
                        Key: `dead/${connectionID}`,
                        ACL: 'private',
                        Body: "0",
                    }))
                break
            }
            return bod
        } catch (e) {
            await new Promise(r => setTimeout(r, delay))
            delay = Math.min(delay * 2, 500)
        }
    }
}

const bandwidthChange = (rtt: { rtt: number }, rttQueue: PQueue, max: { bandwidth: number }, connectionID: string, dstaddr: string, dstport: string, response: Uint8Array<ArrayBufferLike>) => {
    const meseaured = Date.now() - rtt.rtt
    rttQueue.add(() => rtt.rtt = Date.now())
    if ((meseaured) > 4000) {
        max.bandwidth -= (1024 * 100)
        max.bandwidth = Math.max(max.bandwidth, 64 * 1024)
    } else {
        max.bandwidth += (1024 * 100)
        max.bandwidth = Math.max(100 * 1024, max.bandwidth)
    }
    logger(`RTT ${connectionID}-${dstaddr}:${dstport} = ${String(Math.fround(meseaured / (1000))).slice(0, 5)}s for received packet with length of ${Math.fround(response.length / (1024 * 1024))}mb`, "info")
}

const server = net.createServer((socket) => {
    let httpAborter: AbortController | null = null
    socket.on('error', (err) => {
        logger(`Client error: ${err.message}`, "error")
    })
    socket.once('data', (data1: Buffer) => {
        if (data1[0] != 0x05)
            return socket.end()
        const packet_l = data1.length
        if (packet_l >= 3) { // VER
            const reply = Buffer.alloc(2)
            reply[0] = 0x05 // VER
            reply[1] = 0x00 // NO AUTHENTICATION REQUIRED ONLY
            socket.write(reply)
        }
        socket.once('data', async (data: Buffer) => {
            if (data[2] == 0x00 && data.length >= 10) {
                // DST.ADDR, DST.PORT
                let DSTADDR: string
                let DSTPORT
                let portOffset
                switch (data[3]) { // ATYP
                    case 0x01: // IPv4
                        DSTADDR = [data[4], data[5], data[6], data[7]].join('.')
                        portOffset = 8
                        break
                    case 0x03: // DOMAINNAME
                        const numberOfBytes = data.readUInt8(4)
                        DSTADDR = data.subarray(5, 5 + numberOfBytes).toString()
                        portOffset = 5 + numberOfBytes
                        break
                    case 0x04: // IPv6
                        let IPv6: string[] = []
                        for (let i = 4; i < 20; i += 2)
                            IPv6.push(data.readUInt16BE(i).toString(16))
                        DSTADDR = IPv6.join(':')
                        portOffset = 20
                        break
                    default:
                        return
                }
                DSTPORT = data.readUInt16BE(portOffset)
                const ATYP = data[3]
                logger(`ATYP: ${Buffer.from(ATYP.toString()).toString('binary')}, Address: ${DSTADDR}:${DSTPORT}`, "info")
                logger(`CMD: ${Buffer.from(data[1]!.toString()).toString('binary')}`, "info")
                switch (data[1]) { // cmd
                    case 0x01: // CONNECT
                        let pqueue = new PQueue({ concurrency: 1 })
                        let buff: Buffer[] = []
                        let timejerk: NodeJS.Timeout
                        let rttObject = { rtt: 0 }
                        const rttQueue = new PQueue({ concurrency: 1 })
                        let max = { bandwidth: 512 * 1024 }
                        let inSeq = "0"
                        let sent = false
                        let inatervo: NodeJS.Timeout | null
                        socket.on('data', (data: Buffer) => {
                            if (timejerk)
                                clearTimeout(timejerk)
                            pqueue.add(() => {
                                buff.push(data)
                            })
                            timejerk = setTimeout(async () => {
                                pqueue.add(async () => {
                                    let msg: Buffer<ArrayBuffer> | null
                                    let newVersion: Buffer
                                    if (mode == "redis" || mode == "http")
                                        msg = Buffer.concat(buff)
                                    else {
                                        const concatious = Buffer.concat(buff)
                                        const preMsg = Buffer.alloc(10 + concatious.length)
                                        const jerk = crypto.randomBytes(10)
                                        newVersion = jerk
                                        jerk.copy(preMsg, 0)
                                        concatious.copy(preMsg, 10, 0)
                                        msg = preMsg
                                    }

                                    const iv = crypto.randomBytes(12)
                                    const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                    const tag = cipher.getAuthTag()
                                    if (mode == "http") {
                                        if (!httpAborter)
                                            httpAborter = new AbortController()
                                        await rttQueue.add(() => rttObject.rtt = Date.now())
                                        const shit = Buffer.concat([iv, tag, encryptedMsg])
                                        while (!httpAborter.signal.aborted) {
                                            const code = await new Promise<number>((resolve) => {
                                                const req = http.request({
                                                    hostname: config.hostname,
                                                    port: 8000,
                                                    path: `/dc`,
                                                    method: 'POST',
                                                    headers: {
                                                        'cd': connectionID,
                                                        'bd': max.bandwidth,
                                                        'Content-Type': 'application/octet-stream',
                                                        'Content-Length': shit.length
                                                    },
                                                }, (resp) => {
                                                    resp.on('data', () => { })
                                                    resp.on('end', () => {
                                                        resolve(resp.statusCode!)
                                                    })
                                                    resp.on('error', () => {
                                                        resolve(0)
                                                    })
                                                })
                                                req.write(shit)
                                                req.end()
                                            })

                                            if (code == 203) {
                                                await new Promise<void>((resolve) => setTimeout(resolve, 100))
                                                continue
                                            } else {
                                                break
                                            }

                                        }
                                    } else if (mode == "redis") {
                                        logger("Real shit pack")
                                        await redisOp((c) => c!.lpush(`proxy,${connectionID}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    } else {
                                        await rttQueue.add(() => rttObject.rtt = Date.now())
                                        if (config.minimalClient)
                                            sclient.putObject(`proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])).catch((reason) => {
                                                logger(`Problem with pushing batch after informing ${reason}`, "error")
                                            })
                                        else
                                            s3g.send(new PutObjectCommand({
                                                Bucket: bucketName,
                                                Key: `proxy,${connectionID}/${inSeq}`,
                                                ACL: 'private',
                                                Body: Buffer.concat([iv, tag, encryptedMsg]),
                                            })).catch((reason) => {
                                                logger(`Problem with pushing batch after informing ${reason}`, "error")
                                            })
                                        logger(`It took ${Date.now() - rttObject.rtt}ms for pushing batch`, "info")
                                        inSeq = newVersion!.toString('hex')
                                    }
                                    buff = []
                                    sent = true
                                    if (mode == "redis") {
                                        const msgACK = Buffer.from(`${max}`, 'binary')
                                        const ivACK = crypto.randomBytes(12)
                                        const cipherACK = crypto.createCipheriv("aes-256-gcm", symmetricKey, ivACK)
                                        const encryptedMsgACK = Buffer.concat([cipherACK.update(msgACK), cipherACK.final()])
                                        const tagACK = cipherACK.getAuthTag()
                                        if (mode == "redis") {
                                            await rttQueue.add(() => rttObject.rtt = Date.now())
                                            await redisOp((c) => c!.lpush(`ack,${connectionID}`, Buffer.concat([ivACK, tagACK, encryptedMsgACK])))
                                        }
                                    }
                                })
                            }, 100)
                        })
                        let connectionID = crypto.randomUUID()
                        const server_reply = Buffer.alloc(10)
                        server_reply[0] = 0x05 // VER
                        server_reply[1] = 0x00 // REP
                        server_reply[2] = 0x00 // RSV
                        server_reply[3] = 0x01
                        // dummy bound address, its tough to receive this
                        server_reply[4] = 0
                        server_reply[5] = 0
                        server_reply[6] = 0
                        server_reply[7] = 0
                        // dummy port
                        server_reply[8] = 0
                        server_reply[9] = 0
                        socket.write(server_reply)
                        logger(`CONNECT done for ${connectionID} with ${DSTADDR} destination`, "info")

                        logger("Informing for " + connectionID, "info")
                        const msg = Buffer.from(`${DSTADDR},${DSTPORT},${connectionID},${ATYP}`, 'binary')
                        const iv = crypto.randomBytes(12)
                        const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                        const tag = cipher.getAuthTag()
                        if (mode == "http") {
                            logger("Before al bachein")
                            const shit = Buffer.concat([iv, tag, encryptedMsg])
                            await new Promise<void>((resolve, reject) => {
                                const req = http.request({
                                    hostname: config.hostname, port: 8000,
                                    path: `/inform`, method: 'POST',
                                    headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': shit.length },
                                }, (res) => {
                                    res.on("data", () => { })
                                    res.on('end', resolve)
                                })
                                req.on('error', reject)
                                req.write(shit)
                                req.end()
                            })
                            logger("And done")
                        } else if (mode == "redis") {
                            logger(`This raggedy piece of shit inform${config.prefix}`)
                            await redisOp((c) => c!.lpush(`inform${config.prefix}`, Buffer.concat([iv, tag, encryptedMsg])))
                            logger("adwdadw")
                        } else {
                            const key = crypto.randomBytes(10).toString('hex')
                            if (config.minimalClient) {
                                sclient.putObject(`informs/${key}`, Buffer.concat([iv, tag, encryptedMsg])).catch((reason) => {
                                    logger(`Problem with pushing inform ${reason}`, "error")
                                })
                            } else {
                                s3g.send(new PutObjectCommand({
                                    Bucket: bucketName,
                                    Key: `${config.prefix}/informs/${key}`,
                                    ACL: 'private',
                                    Body: Buffer.concat([iv, tag, encryptedMsg]),
                                })).catch((reason) => {
                                    logger(`Problem with pushing batch after informing ${reason}`, "error")
                                })
                            }
                        }
                        if (mode == "redis") {
                            inatervo = setInterval(async () => {
                                if (!sent) {
                                    sent = true
                                    rttQueue.add(() => rttObject.rtt = Date.now())
                                    const msgACK = Buffer.from(`${max}`, 'binary')
                                    const ivACK = crypto.randomBytes(12)
                                    const cipherACK = crypto.createCipheriv("aes-256-gcm", symmetricKey, ivACK)
                                    const encryptedMsgACK = Buffer.concat([cipherACK.update(msgACK), cipherACK.final()])
                                    const tagACK = cipherACK.getAuthTag()
                                    await redisOp((c) => c!.lpush(`ack,${connectionID}`, Buffer.concat([ivACK, tagACK, encryptedMsgACK])))
                                }
                            }, 100)
                        }
                        let blconn: Redis | null

                        const ctl = new AbortController()
                        if (mode == "redis") {
                            if (config.tls == "")
                                blconn = new Redis(config.connstring, {
                                    maxRetriesPerRequest: null,
                                    keepAlive: 10000
                                })
                            else
                                blconn = new Redis(config.connstring, {
                                    maxRetriesPerRequest: null,
                                    keepAlive: 10000,
                                    tls: { servername: config.tls }
                                })
                        }

                        let pinger: NodeJS.Timeout | null
                        if (mode == "redis" && config.pingAllT)
                            pinger = setInterval(async () => {
                                try {
                                    await blconn!.ping()
                                } catch (e) {
                                    logger("pinger: " + e, "info")
                                    clearInterval(pinger!)
                                    clearInterval(inatervo!)
                                    clearImmediate(imedo)
                                    redisOp((c) => c!.del(`ack,${connectionID}`))
                                    redisOp((c) => c!.del(`proxy,${connectionID}`))
                                    redisOp((c) => c!.del(`appserver,${connectionID}`))
                                    socket.end()
                                }
                            }, 10000)

                        socket.once('error', (e) => {
                            logger(`Client error: ${e}`, "error")
                            if (pinger)
                                clearInterval(pinger)
                            if (inatervo)
                                clearInterval(inatervo)
                            clearImmediate(imedo)
                            if (blconn)
                                blconn.quit().catch(() => { })
                        })

                        socket.on('end', async () => {
                            ctl.abort()
                            await pqueue.add(async () => {
                                logger(`Sending half close signal to proxy,${connectionID}`, "info")
                                const msg = Buffer.from('end', 'binary')
                                const iv = crypto.randomBytes(12)
                                const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                const tag = cipher.getAuthTag()
                                if (mode == "http") {
                                    httpAborter?.abort()
                                    const shit = Buffer.concat([iv, tag, encryptedMsg])
                                    const req = http.request({
                                        hostname: config.hostname,
                                        port: 8000,
                                        path: `/end`,
                                        method: 'POST',
                                        headers: {
                                            'cd': connectionID,
                                            'Content-Type': 'application/octet-stream',
                                            'Content-Length': shit.length
                                        }
                                    })
                                    req.write(shit)
                                    req.end()
                                } else if (mode == "redis") {
                                    logger("Writing shitoo")
                                    redisOp((c) => c!.del(`ack,${connectionID}`))
                                    redisOp((c) => c!.del(`appserver,${connectionID}`))
                                    redisOp((c) => c!.lpush(`proxy,${connectionID}`, Buffer.concat([iv, tag, encryptedMsg])))
                                } else {
                                    try {
                                        if (config.minimalClient) {
                                            sclient.putObject(`proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg]))
                                            sclient.putObject(`dead/${connectionID}`, "0")
                                        } else {
                                            s3g.send(new PutObjectCommand({
                                                Bucket: bucketName,
                                                Key: `proxy,${connectionID}/${inSeq}`,
                                                ACL: 'private',
                                                Body: Buffer.concat([iv, tag, encryptedMsg]),
                                            }))
                                            s3g.send(new PutObjectCommand({
                                                Bucket: bucketName,
                                                Key: `dead/${connectionID}`,
                                                ACL: 'private',
                                                Body: "0",
                                            }))
                                        }
                                    } catch (e) {
                                        logger("Problem with s3g " + e, "error")
                                    }
                                }
                                if (pinger)
                                    clearInterval(pinger)
                                if (inatervo)
                                    clearInterval(inatervo)
                                clearImmediate(imedo)
                                if (mode == "s3") {
                                    ctl.abort()
                                }
                                if (blconn)
                                    blconn.quit().catch(() => { })
                            })
                        })

                        if (mode == "redis")
                            blconn!.on('error', () => {
                                logger("blconn error event: " + connectionID, "error")
                                clearInterval(pinger!)
                                clearInterval(inatervo!)
                                clearImmediate(imedo)
                                redisOp((c) => c!.del(`ack,${connectionID}`))
                                redisOp((c) => c!.del(`proxy,${connectionID}`))
                                redisOp((c) => c!.del(`appserver,${connectionID}`))
                                blconn!.disconnect(false)
                                socket.end()
                            })


                        let outSeq = "0"
                        const imedo = setImmediate(async () => { // this dosent need fuckQueue, connection should be smooth, other connection shouldnt work when the we are full
                            while (!ctl.signal.aborted) {
                                try {
                                    let response: ArrayBuffer | Uint8Array<ArrayBufferLike> | undefined
                                    logger("This loop ")
                                    if (blconn) {
                                        logger("Waiting")
                                        response = (await blconn.brpopBuffer(`appserver,${connectionID}`, 0))?.[1]
                                        logger("Unwait")
                                    }
                                    else if (mode == "s3")
                                        response = await popperBuffer(`appserver,${connectionID}/${outSeq}`, connectionID, ctl)
                                    else { // https -> http
                                        const res = await fetch(`http://${config.hostname}:8000/dc`, {
                                            method: "GET",
                                            headers: {
                                                'cd': connectionID,
                                                'bd': `${max.bandwidth}`,
                                            }
                                        })

                                        if (!res.ok) {
                                            logger(`${res.status}`)
                                            ctl.abort()
                                        }
                                        response = Buffer.from(await res.arrayBuffer())
                                        if (!response.length) {
                                            await new Promise<void>((resolve) => {
                                                setTimeout(resolve, 500)
                                            })
                                            continue
                                        }
                                    }
                                    if (!response?.length) {
                                        logger(`server chunk for ${connectionID} is null`, "info")
                                        if (pinger)
                                            clearInterval(pinger)
                                        if (inatervo)
                                            clearInterval(inatervo)
                                        clearImmediate(imedo)
                                        if (blconn)
                                            blconn.quit().catch(() => { })
                                        if (mode == "s3") {
                                            ctl.abort()
                                        } else if (mode == "redis") {
                                            const msg = Buffer.from('end', 'binary')
                                            const iv = crypto.randomBytes(12)
                                            const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                            const tag = cipher.getAuthTag();
                                            redisOp((c) => c!.del(`ack,${connectionID}`))
                                            redisOp((c) => c!.del(`appserver,${connectionID}`))
                                            redisOp((c) => c!.lpush(`proxy,${connectionID}`, Buffer.concat([iv, tag, encryptedMsg])))
                                        }
                                        socket.end()
                                        break
                                    }
                                    sent = false
                                    bandwidthChange(rttObject, rttQueue, max, connectionID, DSTADDR, `${DSTPORT}`, response)
                                    if (mode == "s3")
                                        if (config.minimalClient)
                                            sclient.putObject(`proxyband,${connectionID}/${inSeq}`, Buffer.from(`${max}`))
                                        else
                                            s3g.send(new PutObjectCommand({
                                                Bucket: bucketName,
                                                Key: `proxyband,${connectionID}/${inSeq}`,
                                                ACL: 'private',
                                                Body: Buffer.from(`${max}`),
                                            })).catch((reason) => {
                                                logger(`Problem with pushing batch after informing ${reason}`, "error")
                                            })
                                    const extractIv = response!.subarray(0, 12)
                                    const tag = response!.subarray(12, 28)
                                    const encryptedChunk = response!.subarray(28)
                                    const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
                                    decipher.setAuthTag(tag)
                                    let decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                                    let version: string | null
                                    if (mode == "s3") {
                                        version = decryptedChunk.subarray(0, 10).toString('hex')
                                        outSeq = version
                                        const realMsg = decryptedChunk.subarray(10)
                                        decryptedChunk = realMsg
                                    }
                                    if (!Buffer.from('end', 'binary').compare(decryptedChunk)) {
                                        logger(`server chunk for ${connectionID} is null`, "info")
                                        if (pinger)
                                            clearInterval(pinger)
                                        if (inatervo)
                                            clearInterval(inatervo)
                                        clearImmediate(imedo)
                                        if (blconn)
                                            blconn.quit().catch(() => { })
                                        if (mode == "s3") {
                                            ctl.abort()
                                        } else {
                                            const msg = Buffer.from('end', 'binary')
                                            const iv = crypto.randomBytes(12)
                                            const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                            const tag = cipher.getAuthTag()
                                            redisOp((c) => c!.del(`ack,${connectionID}`))
                                            redisOp((c) => c!.del(`appserver,${connectionID}`))
                                            redisOp((c) => c!.lpush(`proxy,${connectionID}`, Buffer.concat([iv, tag, encryptedMsg])))
                                        }
                                        socket.end()
                                        break
                                    }
                                    socket?.write(decryptedChunk)
                                } catch (error) {
                                    logger("Error here because of shit of !response " + error)
                                    if (mode == "redis") {
                                        clearInterval(pinger!)
                                        const msg = Buffer.from('end', 'binary')
                                        const iv = crypto.randomBytes(12)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        redisOp((c) => c!.del(`ack,${connectionID}`))
                                        redisOp((c) => c!.del(`appserver,${connectionID}`))
                                        redisOp((c) => c!.lpush(`proxy,${connectionID}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    } else if (mode == "s3") {
                                        try {
                                            if (config.minimalClient) {
                                                await sclient.putObject(`proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg]))
                                            } else {
                                                await s3g.send(new PutObjectCommand({
                                                    Bucket: bucketName,
                                                    Key: `proxy,${connectionID}/${inSeq}`,
                                                    ACL: 'private',
                                                    Body: Buffer.concat([iv, tag, encryptedMsg]),
                                                }))
                                            }
                                        } catch (e) {
                                            logger("Problem with s3g " + e, "error")
                                        }
                                    } else {
                                        const msg = Buffer.from('end', 'binary')
                                        const iv = crypto.randomBytes(12)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        const shit = Buffer.concat([iv, tag, encryptedMsg])
                                        const req = http.request({
                                            hostname: config.hostname,
                                            port: 8000,
                                            path: `/end`,
                                            method: 'POST',
                                            headers: {
                                                'cd': connectionID,
                                                'Content-Type': 'application/octet-stream',
                                                'Content-Length': shit.length
                                            }
                                        })
                                        req.write(shit)
                                        req.end()
                                    }
                                    if (inatervo)
                                        clearInterval(inatervo)
                                    clearImmediate(imedo)
                                    socket.end()
                                    break
                                }
                            }
                        })
                        break
                    default:
                        break
                }
            }
        })
    })
})

if (mode == "redis" && config.pingAllT)
    setInterval(async () => {
        try {
            redisOp((c) => c!.ping())
        } catch (e) {
            logger("gPinger: " + e, "info")
        }
    }, 10000)

process.on('uncaughtException', (error) => {
    logger(`Uncaught exception ${error}`, "error")
    console.log(error as any)
})

const finishCallback = async () => {
    logger("Stopping the server", "info")
    server.close()
    if (mode == "http")
        return
    if (conn) {
        logger("Flushing all")
        await conn.flushdb()
    }
    logger("Goodbye", "info")
    exit(0)
}

process.on('SIGTERM', async () => {
    await finishCallback()
})

process.on('SIGINT', async () => {
    await finishCallback()
})

logger("Listening on 1080", "info")
server.listen(1080)

server.on('error', (error) => {
    logger(`Problem with connection with application server ${error.message}`, "error")
})
