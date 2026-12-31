import net, { Socket } from 'net'
import dns from 'dns/promises'
import { Redis } from 'ioredis'
import { exit } from 'process'
import PQueue from 'p-queue'
import crypto from 'node:crypto'
import { S3Client as S3Light } from '@bradenmacdonald/s3-lite-client'
import { DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import https from 'https'
import http from 'http'
import dgram from 'node:dgram'

import config from "../config.json" with {type: 'json'}

const mode = config.mode

function bufferToUuid(buf: Buffer) {
    const hex = buf.toString('hex');
    return [
        hex.slice(0, 8),
        hex.slice(8, 12),
        hex.slice(12, 16),
        hex.slice(16, 20),
        hex.slice(20)
    ].join('-');
}


function logger(param: string, type?: string) {

    if (!config.logger)
        return
    const date = new Date(Date.now())
    console.log(type == "info" ? `[\x1b[33mINFO\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}`
        : (type == "error" ? `[\x1b[31mERR\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}` : param))
}


async function getFastestIP(address: string, port: number): Promise<string | undefined> {
    const workingDNSes = new Map<string, string>()
    let fastestDNSes = new Map<string, string>()
    try {
        const ipv4s = (await dns.resolve(address)).filter(x => x.includes('.'))
        if (ipv4s.length == 0)
            return undefined

        await new Promise<void>(async (resolve, reject) => {
            await Promise.all(ipv4s.map((ipv4) => new Promise<void>((done) => {
                const connection = net.createConnection(port, ipv4)
                const timeo = setTimeout(() => { connection.destroy(); done() }, 3000)
                connection.once('connect', () => {
                    clearTimeout(timeo)
                    connection.destroy()
                    if (!workingDNSes.has(address)) workingDNSes.set(address, ipv4)
                    resolve()
                    done()
                })
                connection.once('error', () => {
                    clearTimeout(timeo)
                    connection.destroy()
                    done()
                })
            })))
            reject()
        })

        if (workingDNSes.get(address))
            fastestDNSes.set(address, workingDNSes.get(address)!)
        return fastestDNSes.get(address)
    } catch (err) {
        return undefined
    }
}

async function readBlocking(sock: net.Socket, timeoutMs: number, buffass: Buffer[], pqueue: PQueue, length: number, finished: AbortController): Promise<Buffer | null> {
    const buffered: Buffer = sock.read()
    if (buffered !== null)
        return buffered

    return new Promise<Buffer | null>((resolve) => {
        let settled = false
        const finish = (v: Buffer | null) => {
            if (settled)
                return
            settled = true
            sock.off('readable', onReadable)
            sock.off('end', onEnd)
            sock.off('error', onError)
            clearTimeout(timer)
            resolve(v)
        }

        const onReadable = () => {
            const c = sock.read()
            if (c !== null) finish(c)
        }
        const onEnd = () => {
            const c = sock.read()
            finish(c)
        }
        const onError = () => finish(null)
        const timer = setTimeout(async () => {
            logger("Timeout has been reached")
            if (!length) {
                logger("Terminating for length's sake")
                finish(null)
                return
            }
            logger("Push the hell out of it")
            pqueue.add(() => {
                finished.abort()
            })
            finish(null)
        }, timeoutMs)
        sock.on('readable', onReadable)
        sock.once('end', onEnd)
        sock.once('error', onError)
    })
}

function makeIv12Byte(n: bigint): Buffer {
    let v = n
    /**
    * server starts from maxint
    * client starts from 0
    */
    const alloced = Buffer.alloc(12)
    for (let i = 0; i < 12; i++) {
        alloced[i] = Number(v & 0xffn)
        v >>= 8n
    }
    return alloced
}

if (mode == "http") {
    const sockets = new Map<string, { socket: Socket | undefined, bandwidth?: number, assumedClientIv?: bigint }>()
    let symmetricKey = Buffer.from(config.symmetricKey, "hex")
    const server = http.createServer(async (req, resp) => {
        try {
            logger(`URL: ${req.url} METHOD ${req.method}`)
            if (!req.url) {
                logger("URL is required")
                resp.writeHead(202)
                resp.end()
                return
            }
            if (req.url.length > 100) {
                logger("URL is too long")
                resp.writeHead(202)
                resp.end()
                return
            }
            if (req.url == "/end") { // if it was end of stream willed by client
                logger("URL end")
                const connectionID = req.headers["cd"] as string
                if (!connectionID) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                if (!sockets.has(connectionID)) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                sockets.get(connectionID)?.socket?.end()
                sockets.delete(connectionID)
                resp.writeHead(202)
                resp.end()
                return
            } else if (req.url == "/inform") {
                logger("URL contains inform")
                const informRequest: Buffer[] = []
                req.on('data', async (bod: Buffer) => {
                    informRequest.push(bod)
                })
                await new Promise((resolve, reject) => {
                    req.on('end', async () => {
                        resolve(reject)
                    })
                })
                const bod = Buffer.concat(informRequest)
                logger("We should get a data here")
                logger("Data Encrypted:\n" + bod.toString("utf8"))
                const extractIv = bod.subarray(0, 12)
                const tag = bod.subarray(12, 28)
                const encryptedChunk = bod.subarray(28)
                const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
                decipher.setAuthTag(tag)
                const decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                logger("Data Decrypted:\n" + decryptedChunk.toString('utf8'))
                const things = decryptedChunk.toString('utf8').split(',')!
                const dstaddr = things[0]!
                const dstport = parseInt(things[1]!)
                const connectionID = things[2]!
                const atyp = things[3]!
                const yesOrNot = await new Promise<boolean>((resolve) => {
                    resolve(sockets.has(connectionID))
                })
                if (!yesOrNot) {
                    let fastestWorkingIP: string | undefined
                    if (atyp === "3")
                        fastestWorkingIP = await getFastestIP(dstaddr, dstport)
                    else
                        fastestWorkingIP = dstaddr
                    if (!fastestWorkingIP) {
                        const iv = crypto.randomBytes(12)
                        const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                        const encryptedMsg = Buffer.concat([cipher.update(Buffer.from("end")), cipher.final()])
                        const tag = cipher.getAuthTag()
                        resp.writeHead(202)
                        resp.end(Buffer.concat([iv, tag, encryptedMsg]))
                        sockets.delete(connectionID)
                        return
                    }
                    const appServer = net.createConnection(dstport, fastestWorkingIP)
                    appServer.on('end', async () => {
                        logger("This happened way before so we fuck ass bitch")
                        sockets.delete(connectionID)
                    })

                    sockets.set(connectionID, { socket: appServer, bandwidth: 512 * 1024 })
                    const res = await new Promise<Boolean>((resolve) => {
                        const connectionTimeout = setTimeout(() => {
                            if (appServer)
                                appServer.destroy()
                            resolve(false)
                        }, 25000)
                        appServer.once('connect', async () => {
                            clearTimeout(connectionTimeout)
                            resolve(true)
                        })
                        appServer.once('error', () => {
                            clearTimeout(connectionTimeout)
                            if (appServer)
                                appServer.destroy()
                            resolve(false)
                        })
                    })
                    if (!res) {
                        resp.writeHead(202)
                        resp.end()
                        sockets.delete(connectionID)
                        return
                    }

                    resp.writeHead(202)
                    resp.end()
                    logger("I wrote for inform")
                    return
                }
            } else if (req.url == "/dc") { // real request, /dc
                logger("BUT I GET THERE RIGHT ???")
                const m = req.method  // read or write?
                const connectionID = req.headers["cd"] as string
                const bandwidth = req.headers["bd"] as string
                if (!connectionID || !bandwidth) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                const yesOrNot = await new Promise<boolean>((resolve) => {
                    resolve(sockets.has(connectionID))
                })

                if (!yesOrNot) {
                    logger("I write")
                    resp.writeHead(203)
                    resp.end()
                    return
                }
                sockets.set(connectionID, { socket: sockets.get(connectionID)!.socket, bandwidth: parseInt(bandwidth) })

                logger("The method is " + m)
                if (m == 'POST') { // r
                    logger("POST")
                    let reqBuff: Buffer[] = []
                    let llength = 0
                    req.on('data', (data: Buffer) => {
                        llength += data.length
                        if (llength > (1024 * 1024 * 10)) {
                            reqBuff = []
                            req.removeAllListeners()
                            return
                        }
                        reqBuff.push(data)
                    })
                    req.on('end', () => {
                        const sag = Buffer.concat(reqBuff)
                        const extractIv = sag.subarray(0, 12)
                        const tag = sag.subarray(12, 28)
                        const encryptedChunk = sag.subarray(28)
                        const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
                        decipher.setAuthTag(tag)
                        let decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                        sockets.get(connectionID)!.socket!.write(decryptedChunk)
                    })
                    resp.writeHead(202)
                    resp.end()
                    return
                } else if (m == 'GET') { // w
                    logger("Shito")
                    let buffass: Buffer[] = []
                    let timeout: NodeJS.Timeout | null = null
                    let length = 0
                    let finished = new AbortController()
                    const pqueue = new PQueue({ concurrency: 1 })
                    logger("I get there right?")
                    while (!finished.signal.aborted) {
                        const sock = await new Promise<{
                            socket: net.Socket | undefined
                            bandwidth?: number
                        } | null>((resolve) => {
                            try {
                                resolve(sockets.get(connectionID)!)
                            } catch (e) {
                                resolve(null)
                            }
                        })
                        const data = await readBlocking(sock?.socket!, 100, buffass, pqueue, length, finished)
                        if (data === null) {
                            if (sock?.socket?.destroyed)
                                finished.abort()
                        } else {
                            length += data.length
                            logger("The length: " + length)
                            buffass.push(data)
                        }
                        if (timeout) {
                            logger("Timeout clear")
                            clearTimeout(timeout)
                        }

                        const bandwidth = sock!.bandwidth!
                        if (length > bandwidth) {
                            logger("we should push right now")
                            pqueue.add(async () => {
                                finished.abort()
                            })
                        }

                    }
                    // well if the socket was still open we let it be open?
                    logger("Here comes reall tunneling")
                    let msg = Buffer.concat(buffass)
                    const iv = crypto.randomBytes(12)
                    const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                    const tag = cipher.getAuthTag()
                    resp.writeHead(202)
                    resp.end(Buffer.concat([iv, tag, encryptedMsg]))
                }
            }
        } catch (e) {
            logger("Fuck ass error " + e)
            resp.writeHead(202)
            resp.end()
            req.removeAllListeners()
        }
    })
    server.listen(8000, "0.0.0.0", () => {
        logger("Listening on 8000", "info")
    })
} else {
    const sclient = new S3Light({
        endPoint: config.endpointUrl,
        region: config.zone,
        accessKey: config.accessKey,
        bucket: config.bucket,
        pathStyle: config.pathstyle,
        secretKey: config.secretKey
    })

    const makeS3 = () => new S3Client({
        region: config.zone,
        endpoint: config.endpointUrl,
        credentials: {
            accessKeyId: config.accessKey,
            secretAccessKey: config.secretKey,
        },
        requestHandler: {
            httpsAgent: new https.Agent({
                keepAlive: true,
                keepAliveMsecs: 30_000,
                timeout: 60_000,
                maxSockets: config.concurrency
            }),
            connectionTimeout: 60_000,
            socketTimeout: 60_000
        },
        retryMode: 'adaptive',
        maxAttempts: 8,
        forcePathStyle: config.pathstyle
    })

    const justForDelete = makeS3()
    const s3 = makeS3()
    const s32 = makeS3()


    if (config.delete && mode == "s3") {
        const pq = new PQueue({ concurrency: 1 })
        setInterval(async () => {
            await pq.add(async () => {
                try {
                    if (config.minimalClient) {
                        await Promise.all(config.prefixes.map(async (key) => {
                            const ls = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/dead/` }), (entry) => entry.key.split('/')![2]!)
                            const ls2 = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/informs/` }), (entry) => entry.key)
                            await Promise.all(ls2.map(async (k) => await sclient.deleteObject(k)))
                            logger("hmm")
                            if (!ls.length)
                                return
                            else
                                logger(`Collecting garbage`, "info")
                            await Promise.all(ls.map(async key1 => {
                                const lsAppServer = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/appserver,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                                await Promise.all(lsAppServer.map(async appServerSeq =>
                                    await sclient.deleteObject(`${key}/appserver,${key1}/${appServerSeq}`)))
                                const lsProxy = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/proxy,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                                await Promise.all(lsProxy.map(async proxySeq =>
                                    await sclient.deleteObject(`${key}/proxy,${key1}/${proxySeq}`)))
                                const lsProxyBand = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/proxyband,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                                await Promise.all(lsProxyBand.map(async proxyBandSeq =>
                                    await sclient.deleteObject(`${key}/proxyband,${key1}/${proxyBandSeq}`)))
                                await sclient.deleteObject(`${key}/dead/${key1}`)
                            }))
                        }))
                    } else {
                        await Promise.all(config.prefixes.map(async (key) => {
                            const ls = await justForDelete.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: `${key}/dead/`,
                            }))
                            if (!ls.Contents?.length)
                                return
                            else
                                logger("Collecting garbage", "info")
                            const ls2 = await justForDelete.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: `${key}/informs/`,
                            }))
                            const informsContents = ls2.Contents?.map(key1 => ({ Key: key1.Key! }))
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
                                logger(`Deleted ${ls2.Contents?.length} inform objects`, "info")
                            } catch (e) {
                                logger("Failed to delete with DeleteObjectsCommand", "info")
                                logger(e as any)
                            }
                            await Promise.all(ls.Contents.map((async (_objectUUID) => {
                                const deadUUID = _objectUUID.Key?.split('/')![2]!
                                const lsAppServer = await justForDelete.send(new ListObjectsV2Command({
                                    Bucket: bucketName,
                                    Prefix: `${key}/appserver,${deadUUID}/`,
                                }))
                                logger(`${lsAppServer.Contents}`)
                                const lsProxy = await justForDelete.send(new ListObjectsV2Command({
                                    Bucket: bucketName,
                                    Prefix: `${key}/proxy,${deadUUID}/`,
                                }))
                                const lsProxyBand = await justForDelete.send(new ListObjectsV2Command({
                                    Bucket: bucketName,
                                    Prefix: `${key}/proxyband,${deadUUID}/`,
                                }))
                                const appServerContents = lsAppServer.Contents?.map(key => ({ Key: key.Key! }))
                                const proxyContents = lsProxy.Contents?.map(key => ({ Key: key.Key! }))
                                const proxyBandContents = lsProxyBand.Contents?.map(key => ({ Key: key.Key! }))
                                try {
                                    if (proxyBandContents && proxyBandContents.length > 0)
                                        if (!config.deleteManual) {
                                            await justForDelete.send(
                                                new DeleteObjectsCommand({
                                                    Bucket: bucketName,
                                                    Delete: {
                                                        Objects: proxyBandContents
                                                    },
                                                })
                                            )
                                        }
                                        else
                                            await Promise.all(proxyBandContents.map(async (key) => {
                                                await justForDelete.send(new DeleteObjectCommand({
                                                    Bucket: bucketName,
                                                    Key: key.Key
                                                }))
                                            }))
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
                                    logger(`Deleted ${(proxyContents?.length ?? 0) + (appServerContents?.length ?? 0) + (proxyBandContents?.length ?? 0) + 1} objects after deleting informs`, "info")
                                } catch (e) {
                                    logger("Failed to delete with DeleteObjectsCommand", "info")
                                    logger(e as any)
                                }
                            })))
                        }))
                    }
                } catch (e) {
                    logger(`Loop deletion error ${e}`, "error")
                }
            })
        }, 2000)
    }

    const bucketName = config.bucket

    const getObj = async (k: string) => {
        if (config.minimalClient) {
            const data = await sclient.getObject(k)
            return Buffer.from(await data.arrayBuffer())
        } else {
            const data = await s3.send(new GetObjectCommand({ Bucket: bucketName, Key: k }))
            return Buffer.from(await data.Body!.transformToByteArray())
        }
    }
    const putObj = async (k: string, body: any) => {
        if (config.minimalClient) await sclient.putObject(k, body)
        else await s3.send(new PutObjectCommand({ Bucket: bucketName, Key: k, ACL: 'private', Body: body }))
    }
    const delObj = async (k: string) => {
        if (config.minimalClient) await sclient.deleteObject(k)
        else await s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: k }))
    }

    function getUdpHandle(sock: any): {
        recvStart(): number;
        recvStop(): number;
        bind(ip: string, port: number, flags: number): number;
        bind6(ip: string, port: number, flags: number): number;
        send(req: unknown, list: Buffer[], count: number, port: number, ip: string, hasCallback: boolean): number;
        close(callback?: () => void): void;
        getpeername(out: Record<string, unknown>): number;
        getsockname(out: Record<string, unknown>): number;
        setTTL(ttl: number): number;
        setBroadcast(flag: number): number;
        setMulticastTTL(ttl: number): number;
        setMulticastLoopback(flag: number): number;
        addMembership(multicastAddr: string, interfaceAddr?: string): number;
        dropMembership(multicastAddr: string, interfaceAddr?: string): number;
        fd: number;
    } {
        const stateSymbol = Object.getOwnPropertySymbols(sock).find(
            (sym) => sym.description === 'state symbol'
        );
        return sock[stateSymbol!]?.handle;
    }

    const makeRedis = () => config.tls == "" ? new Redis(config.connstring, {
        maxRetriesPerRequest: null,
        keepAlive: 10000
    }) : new Redis(config.connstring, {
        maxRetriesPerRequest: null,
        keepAlive: 10000,
        tls: { servername: config.tls }
    })

    let conn: Redis
    if (mode == 'redis')
        conn = makeRedis()

    function keyReady(s: any): Promise<void> {
        if (s.ready) return Promise.resolve()
        return new Promise<void>((r) => s.waiters.push(r))
    }
    function signalKeyReady(s: any): void {
        s.ready = true
        for (const w of s.waiters.splice(0)) w()
    }
    function resetKeyReady(s: any): void {
        s.ready = false
    }

    const mapOfKeys: Map<string, {
        key?: crypto.KeyPairExportResult<{}>,
        clientPublicKey?: crypto.KeyObject,
        symmetricKey?: Buffer,
        symmetricKeyQueue?: PQueue,
        ready?: boolean,
        waiters?: Array<() => void>,
        tim?: number,
        hmac?: Buffer,
        sockets?: Map<string, { socket: Socket | dgram.Socket | undefined, bandwidth?: number, assumedClientIv?: bigint }>,
        seenInformsQueue?: PQueue,
        seenInforms?: Map<string, any> // might be absurd but i do this to make map collide leaser
    }> = new Map()
    for (let i = 0; i < config.prefixes.length; i++)
        mapOfKeys.set(config.prefixes[i]!, {
            ready: false,
            tim: Date.now(),
            waiters: [],
            sockets: new Map(),
            seenInforms: new Map(),
            seenInformsQueue: new PQueue({ concurrency: 1 }),
            symmetricKeyQueue: new PQueue({ concurrency: 1 })
        })

    for (let i = 0; i < config.prefixes.length; i++) {
        setImmediate(async () => {
            while (true) {
                const get = mapOfKeys.get(config.prefixes[i]!)!

                const needsRotation = (Date.now() - (get.tim ?? 0)) > 300000

                if (needsRotation) {
                    resetKeyReady(get)
                    get.key = crypto.generateKeyPairSync('x25519')
                    get.tim = Date.now()
                    mapOfKeys.set(config.prefixes[i]!, get)
                }
                const secret = Buffer.from(config.hmacSHA256s[i]!, 'base64')

                try {
                    if (mode == "redis") {
                        let conn1: Redis
                        if (config.tls == "")
                            conn1 = new Redis(config.connstring, { maxRetriesPerRequest: null, keepAlive: 10000 })
                        else
                            conn1 = new Redis(config.connstring, { maxRetriesPerRequest: null, keepAlive: 10000, tls: { servername: config.tls } })
                        try {
                            const clientData = (await conn1.brpopBuffer(`pkeyHandshake/${config.prefixes[i]}`, 0))?.[1]
                            if (!clientData || clientData.length !== 32) {
                                logger("Bad pkeyHandshake payload " + clientData?.length, "error")
                                continue
                            }
                            const uid = clientData.subarray(0, 16)
                            const randomBuffer = clientData.subarray(16, 32)
                            const serverBuffer = crypto.randomBytes(16)
                            const serverWillingHmac = crypto.createHmac("sha256", secret).update(serverBuffer).digest()
                            const hmacOfRandomBuffer = crypto.createHmac("sha256", secret).update(randomBuffer).digest()
                            await conn1.lpush(`pkeyHandshake/${config.prefixes[i]}/${uid.toString('hex')}`, Buffer.concat([serverBuffer, hmacOfRandomBuffer]))

                            const secondData = (await conn1.brpopBuffer(`pkeyHandshake2/${config.prefixes[i]}/${uid.toString('hex')}`, 10))?.[1]
                            if (!secondData || secondData.length !== 80) {
                                logger("Bad/missing pkeyHandshake2 payload (want 80 bytes = secondRandomBuffer+clientPub), got " + secondData?.length, "error")
                                continue
                            }

                            if (!crypto.timingSafeEqual(serverWillingHmac, secondData.subarray(48, 80))) {
                                logger("Returning", "error")
                                continue
                            }

                            get.key = crypto.generateKeyPairSync('x25519')
                            get.tim = Date.now()
                            mapOfKeys.set(config.prefixes[i]!, get)
                            resetKeyReady(get)
                            const serverPublicKeySend = Buffer.from(get.key.publicKey!.export({ format: 'jwk' }).x!, 'base64url')
                            const secondRandomBuffer = secondData.subarray(0, 16)
                            const clientPubRaw = secondData.subarray(16, 48)
                            const secondHmacOfRandomBuffer = crypto.createHmac("sha256", secret).update(secondRandomBuffer).digest()
                            await conn1.lpush(`pkeyHandshake2A/${config.prefixes[i]}/${uid.toString('hex')}`,
                                Buffer.concat([secondHmacOfRandomBuffer, serverPublicKeySend]))

                            get.clientPublicKey = crypto.createPublicKey({
                                key: { kty: 'OKP', crv: 'X25519', x: clientPubRaw.toString('base64url') },
                                format: 'jwk',
                            })
                            get.hmac = secondHmacOfRandomBuffer

                            await get.symmetricKeyQueue!.add(() => get.symmetricKey = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                                publicKey: get.clientPublicKey!, privateKey: get.key!.privateKey!
                            }), secret, secondHmacOfRandomBuffer, 32)))

                            get.tim = Date.now()
                            mapOfKeys.set(config.prefixes[i]!, get)
                            signalKeyReady(get)
                            logger(`Handshake complete for ${config.prefixes[i]}`, "info")
                        } finally {
                            conn1.disconnect()
                        }
                    } else if (mode == "s3") {
                        let clientData: Buffer | null = null
                        const wait1 = Date.now()
                        while (Date.now() - wait1 < 60000) {
                            try {
                                clientData = await getObj(`pkeyHandshake/${config.prefixes[i]}`)
                                await delObj(`pkeyHandshake/${config.prefixes[i]}`)
                                await delObj(`pkeyHandshake/${config.prefixes[i]}`)
                                break
                            } catch {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }
                        }

                        if (!clientData || clientData.length !== 32) {
                            logger("Timeout/bad payload waiting for pkeyHandshake", "info")
                            continue
                        }
                        const uid = clientData.subarray(0, 16)
                        const serverRandomBuffer = crypto.randomBytes(16)
                        const randomBuffer = clientData.subarray(16, 32)
                        const serverWillingHmacBuffer = crypto.createHmac("sha256", secret).update(serverRandomBuffer).digest()
                        const hmacOfRandomBuffer = crypto.createHmac("sha256", secret).update(randomBuffer).digest()
                        await putObj(`pkeyHandshake/${config.prefixes[i]}/${uid.toString('hex')}`, Buffer.concat([serverRandomBuffer, hmacOfRandomBuffer]))

                        let secondData: Buffer | null = null
                        const wait2 = Date.now()
                        while (Date.now() - wait2 < 60000) {
                            try {
                                secondData = await getObj(`pkeyHandshake2/${config.prefixes[i]}/${uid.toString('hex')}`)
                                await delObj(`pkeyHandshake2/${config.prefixes[i]}/${uid.toString('hex')}`)
                                break
                            } catch {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }
                        }

                        if (!secondData || secondData.length !== 80) {
                            logger("Timeout/bad payload waiting for pkeyHandshake2", "info")
                            continue
                        }

                        if (!crypto.timingSafeEqual(secondData.subarray(48, 80), serverWillingHmacBuffer)) {
                            logger("Returning", "info")
                            continue
                        }
                        const secondRandomBuffer = secondData.subarray(0, 16)
                        const clientPubRaw = secondData.subarray(16, 48)
                        const secondHmacOfRandomBuffer = crypto.createHmac("sha256", secret).update(secondRandomBuffer).digest()
                        get.key = crypto.generateKeyPairSync('x25519')
                        get.tim = Date.now()
                        mapOfKeys.set(config.prefixes[i]!, get)
                        resetKeyReady(get)
                        const serverPublicKeySend = Buffer.from(get.key.publicKey!.export({ format: 'jwk' }).x!, 'base64url')
                        await putObj(`pkeyHandshake2A/${config.prefixes[i]}/${uid.toString('hex')}`,
                            Buffer.concat([secondHmacOfRandomBuffer, serverPublicKeySend]))

                        get.clientPublicKey = crypto.createPublicKey({
                            key: { kty: 'OKP', crv: 'X25519', x: clientPubRaw.toString('base64url') },
                            format: 'jwk',
                        })
                        get.hmac = secondHmacOfRandomBuffer
                        await get.symmetricKeyQueue!.add(() => get.symmetricKey = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                            publicKey: get.clientPublicKey!, privateKey: get.key!.privateKey!
                        }), secret, secondHmacOfRandomBuffer, 32)))

                        get.tim = Date.now()
                        mapOfKeys.set(config.prefixes[i]!, get)
                        signalKeyReady(get)
                        logger(`Handshake complete for ${config.prefixes[i]}`, "info")
                    }
                } catch (e) {
                    logger("Handshake error: " + e, "error")
                    await new Promise(r => setTimeout(r, 1000))
                }
            }
        })
    }

    async function popperBuffer2(key: string, prefix: string, connectionID: string, ctl: AbortController) {
        let delay = 10
        for (let i = 0; i < 200; i++) {
            try {
                if (ctl.signal.aborted) {
                    if (mapOfKeys.get(key)?.sockets?.has(connectionID))
                        mapOfKeys.get(key)?.sockets?.delete(connectionID)
                    await putObj(`${prefix}/dead/${connectionID}`, "0")
                    return undefined
                }
                return await getObj(key)
            } catch (e) {
                await new Promise(r => setTimeout(r, delay))
                delay = Math.min(delay ** 2, 500)
            }
        }
    }

    const prefixIndex = (p: string) => config.prefixes.indexOf(p)
    const secretFor = (p: string) => Buffer.from(config.hmacSHA256s[prefixIndex(p)]!, 'base64')
    const callback = (payload: Uint8Array<ArrayBufferLike>, prefix: string) => {
        setImmediate(async () => {
            try {
                const extractIv = payload.subarray(0, 12)
                const tag = payload.subarray(12, 28)
                const connectionID = bufferToUuid(Buffer.from(payload.subarray(28, 44)))

                let baddi = false
                await mapOfKeys.get(prefix)!.seenInformsQueue!.add(() => {
                    if (mapOfKeys.get(prefix)!.seenInforms!.has(connectionID)) {
                        logger(`this ${connectionID} id already been made in this prefix, probably an attack attempt`, "error")
                        baddi = true
                    } else
                        mapOfKeys.get(prefix)!.seenInforms!.set(connectionID, {})
                })
                if (baddi) {
                    logger(`${connectionID} is already consumed, this might be an attack attempt`, "error")
                    return
                }
                const encryptedChunk = payload.subarray(44)
                let decipher: crypto.DecipherGCM
                await mapOfKeys.get(prefix)!.symmetricKeyQueue!.add(() => decipher = crypto.createDecipheriv("aes-256-gcm", mapOfKeys.get(prefix)!.symmetricKey!, extractIv))
                decipher!.setAuthTag(tag)
                decipher!.setAAD(payload.subarray(28, 44), { plaintextLength: encryptedChunk.length })
                const decryptedChunk1 = Buffer.concat([decipher!.update(encryptedChunk), decipher!.final()])
                const things = decryptedChunk1.toString('utf8').split(',')!
                const dh: { dh: Buffer | undefined } = { dh: undefined }
                await keyReady(mapOfKeys.get(prefix)).finally(() => {
                    dh.dh = crypto.diffieHellman({
                        publicKey: crypto.createPublicKey({
                            key: { kty: 'OKP', crv: 'X25519', x: things[3]! },
                            format: 'jwk',
                        }), privateKey: mapOfKeys.get(prefix)!.key!.privateKey!
                    })
                })

                let dstaddr = things[0]!
                let dstport = parseInt(things[1]!)
                const atyp = things[2]!
                let cmd = "1"
                let fastestWorkingIP: string | undefined
                if (dstaddr == "0.0.0.0") {
                    cmd = "3"
                    return
                }
                //If cmd is 3 we should change listener to listen on udp datagrams, every destination is different
                let clientIv = 0n
                let clientAIv = 0n
                let once = false
                const clientIvQueue = new PQueue({ concurrency: 1 })
                const clientAIvQueue = new PQueue({ concurrency: 1 })
                let serverIv = (0n << 96n) - 1n
                let iv: Buffer
                const serverIvQueue = new PQueue({ concurrency: 1 })
                const usingSymmetricKey1 = Buffer.from(crypto.hkdfSync('sha256', dh.dh!, secretFor(prefix), `normal${connectionID}`, 32))
                const usingSymmetricKeyACK = Buffer.from(crypto.hkdfSync('sha256', dh.dh!, secretFor(prefix), `ack${connectionID}`, 32))
                let appServer: dgram.Socket | Socket
                if (cmd == "3")
                    appServer = dgram.createSocket('udp4')
                let blconn1: Redis
                if (mode == "redis")
                    blconn1 = makeRedis()

                let ackconn: Redis | null
                if (mode == "redis")
                    ackconn = makeRedis()

                if (mode == "redis" && config.pingAllT)
                    try {
                        await blconn1!.ping()
                        await ackconn!.ping()
                    } catch (e) {
                        return
                    }

                let pinger: NodeJS.Timeout | null
                if (mode == "redis" && config.pingAllT)
                    pinger = setInterval(async () => {
                        try {
                            await blconn1!.ping()
                            await ackconn!.ping()
                        } catch (e) {
                            clearInterval(pinger!)
                            blconn1!.disconnect()
                            ackconn!.disconnect()
                            clearInterval(interv!)
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        }
                    }, 10000)

                let bandwidth = { dumber: 512 * 1024 }
                const bandwidthQueue = new PQueue({ concurrency: 1 })
                const intervQueue = new PQueue({ concurrency: 1 })
                const interv = mode == "redis" ? setInterval(async () => {
                    await intervQueue.add(async () => {
                        try {
                            let buffered: Uint8Array<ArrayBufferLike> | undefined
                            if (mode == "redis") {
                                buffered = (await ackconn!.brpopBuffer(`${prefix}/ack,${connectionID}`, 0))?.[1]
                                if (!buffered) {
                                    logger(`We recaived a null buffer for bandwidth request in ${connectionID}:${dstaddr}:${dstport}? this might be an attack attempt`, "error")
                                    return
                                }
                                const extractIvACK = buffered!.subarray(0, 12)
                                let bad = false
                                await clientAIvQueue.add(() => {
                                    if (makeIv12Byte(clientAIv).equals(extractIvACK))
                                        clientAIv += 1n
                                    else
                                        bad = true
                                })
                                if (bad) {
                                    logger(`Iv dosen't seem to be good for ${connectionID}:${dstaddr}:${dstport}, this might be an attack attempt`, "error")
                                    return
                                }
                                const tagACK = buffered!.subarray(12, 28)
                                const encryptedChunkACK = buffered!.subarray(28)
                                const decipherACK = crypto.createDecipheriv("aes-256-gcm", usingSymmetricKeyACK, extractIvACK)
                                decipherACK.setAuthTag(tagACK)
                                const decryptedChunkACK = Buffer.concat([decipherACK.update(encryptedChunkACK), decipherACK.final()])
                                bandwidthQueue.add(() => bandwidth.dumber = parseInt(decryptedChunkACK.toString('utf8')))
                            }
                        } catch (e) {
                            logger(e as any, "error")
                        }
                    })
                }, 1000) : null
                if (mode == "s3")
                    setImmediate(async () => {
                        while (!(aborti.signal.aborted)) {
                            try {
                                const bod = await getObj(`${prefix}/proxyband,${connectionID}/${inSeq}`)
                                bandwidth.dumber = parseInt(bod.toString())
                                await new Promise((resolve) => setTimeout(resolve, 1000))
                            } catch (e) {
                                await new Promise((resolve) => setTimeout(resolve, 1000))
                                continue
                            }
                        }
                    })

                let inSeq = "0"
                let outSeq = "0"
                const aborti = new AbortController()
                while (mode == "s3" ? !(aborti.signal.aborted) : true) {
                    let request: Buffer | undefined
                    if (mode != "s3") {
                        request = (await blconn1!.brpopBuffer(`${prefix}/proxy,${connectionID}/${inSeq}`, 0))?.[1]
                    } else {
                        logger(`${prefix}/proxy,${connectionID}/${inSeq}`)
                        request = await popperBuffer2(`${prefix}/proxy,${connectionID}/${inSeq}`, prefix, connectionID, aborti)
                    }
                    if (!request) {
                        if (cmd == "1")
                            (mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket as Socket)?.end()
                        mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                        mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        if (mode == "redis") {
                            clearInterval(pinger!)
                            await blconn1!.del(`${prefix}/appserver,${connectionID}`)
                            blconn1!.disconnect()
                            ackconn!.disconnect()
                            clearInterval(interv!)
                        }
                        aborti.abort()
                        break
                    }
                    const extractIv = request!.subarray(0, 12)
                    let bad = false
                    await clientIvQueue.add(() => {
                        if (makeIv12Byte(clientIv).equals(extractIv))
                            clientIv += 1n
                        else
                            bad = true
                    })
                    if (bad) {
                        logger(`Iv in our popperBuffer loop dosen't seem good within ${connectionID}:${dstaddr}:${dstport}, this might be an attack attempt`, "error")
                        return
                    }
                    const tag = request!.subarray(12, 28)
                    const encryptedChunk = request!.subarray(28)
                    const decipher = crypto.createDecipheriv("aes-256-gcm", usingSymmetricKey1, extractIv)
                    decipher.setAuthTag(tag)
                    const decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                    if (!Buffer.from('end', 'binary').compare(decryptedChunk)) {
                        logger(`Freeing memory from client request in ${connectionID}:${dstaddr}:${dstport}`, "info")
                        if (cmd == "1")
                            (mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket as Socket)?.end()
                        mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                        mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        aborti.abort()
                        if (mode == "redis") {
                            clearInterval(interv!)
                            clearInterval(pinger!)
                            blconn1!.disconnect()
                            ackconn!.disconnect()
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        }
                        break
                    }
                    let portOffset1: number
                    let m: Buffer
                    if (cmd == "3") {
                        let DSTADDR1: string
                        m = decryptedChunk.subarray(10)
                        switch (m[3]) { // ATYP
                            case 0x01: // IPv4
                                DSTADDR1 = [m[4], m[5], m[6], m[7]].join('.')
                                portOffset1 = 8
                                break
                            case 0x03: // DOMAINNAME
                                const numberOfBytes = m.readUInt8(4)
                                DSTADDR1 = m.subarray(5, 5 + numberOfBytes).toString()
                                portOffset1 = 5 + numberOfBytes
                                break
                            case 0x04: // IPv6
                                let IPv6: string[] = []
                                for (let i = 4; i < 20; i += 2)
                                    IPv6.push(m.readUInt16BE(i).toString(16))
                                DSTADDR1 = IPv6.join(':')
                                portOffset1 = 20
                                break
                            default:
                                return
                        }
                        dstport = m.readUInt16BE(portOffset1)
                        dstaddr = DSTADDR1
                        if (atyp === "3")
                            fastestWorkingIP = await getFastestIP(dstaddr, dstport)
                        else
                            fastestWorkingIP = dstaddr;
                        let breakOrNot = false
                        await new Promise<void>((resolve, reject) => {
                            (appServer! as dgram.Socket).once('error', reject);
                            (appServer! as dgram.Socket).bind(0, '127.0.0.1', () => {
                                (appServer! as dgram.Socket).off('error', reject)
                                resolve()
                            })
                        }).catch((e) => {
                            logger(`UDP bind failed: ${e}`, "error")
                            breakOrNot = true
                        })
                        if (breakOrNot)
                            throw new Error("UDP ERROR");
                    }
                    const newVersion = decryptedChunk.subarray(0, 10)
                    inSeq = newVersion.toString('hex')
                    const realMsg = cmd == "3" ? m!.subarray(portOffset1!) : decryptedChunk.subarray(10)
                    if (!mapOfKeys.get(prefix)!.sockets!.has(connectionID)) {
                        if (!fastestWorkingIP) {
                            if (atyp === "3")
                                fastestWorkingIP = await getFastestIP(dstaddr, dstport)
                            else
                                fastestWorkingIP = dstaddr
                            if (!fastestWorkingIP) {
                                let msg = Buffer.from('end', 'binary')
                                let ivCopy: Buffer
                                await serverIvQueue.add(() => {
                                    iv = makeIv12Byte(serverIv--)
                                    ivCopy = iv
                                })
                                const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                const tag = cipher.getAuthTag()
                                if (mode != "s3")
                                    await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                else
                                    try {
                                        await putObj(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                    } catch (reason) {
                                        logger(`Problem with ${connectionID}:${dstaddr}:${dstport} => \n${reason as any}`, "error")
                                    }

                                if (mode == "redis") {
                                    clearInterval(interv!)
                                    clearInterval(pinger!)
                                    blconn1!.disconnect()
                                    ackconn!.disconnect()
                                }
                                mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                                break
                            }
                        }
                        if (cmd == "1")
                            appServer = net.createConnection(dstport, fastestWorkingIP)
                        const endThere = async () => {
                            logger(`FIN packet thrown, error for ${connectionID}:${dstaddr}:${dstport}`, "info")
                            let msg = Buffer.from('end', 'binary')
                            let ivCopy: Buffer
                            await serverIvQueue.add(() => {
                                iv = makeIv12Byte(serverIv--)
                                ivCopy = iv
                            })
                            const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                            const tag = cipher.getAuthTag()
                            if (mode != "s3")
                                await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                            else
                                try {
                                    await putObj(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                } catch (reason) {
                                    logger(`Problem with ${connectionID}:${dstaddr}:${dstport} => \n${reason as any}`, "error")
                                }
                            aborti.abort()
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.disconnect()
                                ackconn!.disconnect()
                                mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            }
                        }
                        cmd == "1" ? (appServer! as Socket).on('end', endThere) : (appServer! as dgram.Socket).on('close', endThere);
                        if (cmd == "1")
                            (appServer! as Socket).setTimeout(60000);
                        if (cmd == "1")
                            (appServer! as Socket).on('timeout', () => {
                                logger(`Timeout Occurred for ${connectionID}:${dstaddr}:${dstport}`, "info")
                                aborti.abort()
                                if (mode == "redis") {
                                    clearInterval(interv!)
                                    clearInterval(pinger!)
                                    blconn1!.disconnect()
                                    ackconn!.disconnect()
                                    mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                    mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                                }
                            })

                        mapOfKeys.get(prefix)!.sockets!.set(connectionID, { socket: appServer! })
                        const res = await new Promise<Boolean>((resolve) => {
                            const connectionTimeout = setTimeout(() => {
                                if (appServer)
                                    cmd == "1" ? (appServer as Socket).destroy() : (appServer as dgram.Socket)?.disconnect()
                                resolve(false)
                            }, 25000)
                            const ass = async () => {
                                clearTimeout(connectionTimeout)
                                resolve(true)
                            }
                            cmd == "1" ? (appServer as Socket).once('connect', ass) : (appServer as dgram.Socket).once('connect', ass)
                            const assrror = () => {
                                clearTimeout(connectionTimeout)
                                if (appServer)
                                    cmd == "1" ? (appServer as Socket).destroy() : (appServer as dgram.Socket)?.disconnect()
                                resolve(false)
                            }
                            cmd == "1" ? (appServer as Socket).once('error', assrror) : (appServer as dgram.Socket).once('error', assrror)
                        })
                        if (!res) {
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.disconnect()
                                ackconn!.disconnect()
                            }
                            break
                        }

                        cmd == "1" ? (appServer! as Socket)?.write(realMsg!)
                            : (appServer! as dgram.Socket)?.send(realMsg!, dstport, fastestWorkingIP, (err, _) => {
                                if (err)
                                    endThere()
                            })
                        let buffass: Buffer[] = []
                        let timeout: NodeJS.Timeout
                        let pqueue = new PQueue({ concurrency: 1 })
                        let length = 0
                        const dataChannel = (data: Buffer) => {
                            if (timeout)
                                clearTimeout(timeout)
                            cmd == "1" ? (appServer as Socket).pause() : getUdpHandle(appServer as dgram.Socket).recvStop()
                            pqueue.add(async () => {
                                length += data.length
                                buffass.push(data)
                                if (length > bandwidth.dumber) {
                                    let msg: Buffer<ArrayBuffer> | null
                                    const concatious = Buffer.concat(buffass)
                                    const preMsg = Buffer.alloc(10 + concatious.length)
                                    const jerk = crypto.randomBytes(10)
                                    const newVersion: Buffer = jerk
                                    jerk.copy(preMsg, 0, 0, 10)
                                    concatious.copy(preMsg, 10, 0)
                                    msg = preMsg
                                    let ivCopy: Buffer
                                    await serverIvQueue.add(() => {
                                        iv = makeIv12Byte(serverIv--)
                                        ivCopy = iv
                                    })
                                    const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                    const tag = cipher.getAuthTag()
                                    if (mode != "s3")
                                        await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                    else
                                        try {
                                            await putObj(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                        } catch (reason) {
                                            logger(`Problem with ${connectionID}:${dstaddr}:${dstport} => \n${reason as any}`, "error")
                                        }

                                    outSeq = newVersion!.toString('hex')
                                    buffass = []
                                    length = 0
                                }
                                timeout = setTimeout(() => {
                                    if (!length)
                                        return
                                    pqueue.add(async () => {
                                        let msg: Buffer<ArrayBuffer> | null
                                        const concatious = Buffer.concat(buffass)
                                        const preMsg = Buffer.alloc(10 + concatious.length)
                                        const jerk = crypto.randomBytes(10)
                                        const newVersion = jerk
                                        jerk.copy(preMsg, 0, 0, 10)
                                        concatious.copy(preMsg, 10, 0)
                                        msg = preMsg
                                        let ivCopy: Buffer
                                        await serverIvQueue.add(() => {
                                            iv = makeIv12Byte(serverIv--)
                                            ivCopy = iv
                                        })
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        if (mode != "s3")
                                            await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                        else
                                            try {
                                                await putObj(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                            } catch (reason) {
                                                logger(`Problem with ${connectionID}:${dstaddr}:${dstport} => \n${reason as any}`, "error")
                                            }
                                        outSeq = newVersion!.toString('hex')
                                        buffass = []
                                        length = 0
                                    })
                                }, 100)
                            }).finally(() => cmd == "1" ? (appServer as Socket).resume() : getUdpHandle(appServer as dgram.Socket).recvStart())
                        }
                        if (cmd == "1")
                            (appServer! as Socket).on('data', dataChannel)
                        else
                            (appServer! as dgram.Socket).on('message', (data, _) => dataChannel(data))
                    } else
                        cmd == "1" ? (mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket as Socket)?.write(realMsg!)
                            : (mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket as dgram.Socket)?.send(realMsg!, dstport, fastestWorkingIP, async (err, _) => {
                                if (err) {
                                    logger(`Failed to send buffer to UDP ${connectionID}-${dstaddr}-${dstport}`, "error")
                                    let msg = Buffer.from('end', 'binary')
                                    let ivCopy: Buffer
                                    await serverIvQueue.add(() => {
                                        iv = makeIv12Byte(serverIv--)
                                        ivCopy = iv
                                    })
                                    const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                    const tag = cipher.getAuthTag()
                                    if (mode != "s3")
                                        await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                    else
                                        try {
                                            await putObj(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                        } catch (reason) {
                                            logger(`Problem with ${connectionID}:${dstaddr}:${dstport} => \n${reason as any}`, "error")
                                        }
                                    logger(`FIN packet thrown error for ${connectionID}:${dstaddr}:${dstport}`, "info")
                                    aborti.abort()
                                    if (mode == "redis") {
                                        clearInterval(interv!)
                                        clearInterval(pinger!)
                                        blconn1!.disconnect()
                                        ackconn!.disconnect()
                                        mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                        mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                                    }
                                }
                            })
                }
            } catch (e) {
                logger(e as any)
            }
        })
    }

    let usedInforms: string[] = []
    const promisePool = new PQueue({ concurrency: 1000 })
    setImmediate(async () => {
        await Promise.all(config.prefixes.map(async (prefix) => {
            if (mode == "redis") {
                setImmediate(async () => {
                    const blconn = makeRedis()
                    if (config.pingAllT)
                        setInterval(async () => {
                            try {
                                await blconn.ping()
                            } catch (e) {
                            }
                        }, 10000)

                    while (true) {
                        try {
                            const payload = (await blconn.brpopBuffer(`inform${prefix}`, 0))?.[1]!
                            if (payload.byteLength > 1000) {
                                logger("Received a big inform, this might be attack, dropping it", "error")
                                return
                            }
                            logger(`inform${prefix}-${bufferToUuid(payload.subarray(28, 44)!)}`, "info")
                            callback(payload, prefix)
                        } catch (e) {
                            await new Promise(r => setTimeout(r, 500))
                            logger(`In our inform buffer wasn't ok or there's a connectivity issue => \n` + e as any, "error")
                            continue
                        }
                    }

                })
            } else {
                while (true) {
                    try {
                        if (config.minimalClient) {
                            const ls = new Map((await Array.fromAsync(sclient.listObjects({ prefix: prefix + "/informs/" }), (entry) => entry.key)).map(k => [k, null]))

                            if (!ls.size) {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }

                            const newLs = ls
                            const containList: string[] = []
                            for (const [element] of newLs) {
                                if (usedInforms.includes(element)) {
                                    containList.push(element)
                                    ls.delete(element)
                                }
                            }
                            promisePool.add(async () => {
                                await Promise.all(containList.map(async (key) => {
                                    await sclient.deleteObject(key)
                                }))
                            })
                            await Promise.all(ls.entries().map(async ([key]) => {
                                try {
                                    const daljerk = await sclient.getObject(key)
                                    callback(new Uint8Array(await daljerk.arrayBuffer()), prefix)
                                } catch (e) {
                                    logger("Bad batch => \n" + e as any, "error")
                                }
                            })).catch((e) => {
                                logger("Problem in inner loop " + e, "error")
                            })
                            for (const [inform] of ls)
                                usedInforms.push(inform)
                            if (usedInforms.length >= 10000) {
                                logger("Refreshing usedInforms collection", "info")
                                usedInforms = []
                            }

                        } else {
                            const data = await s32.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: prefix + "/informs/",
                            }))

                            if (!data.Contents || !data.Contents.length) {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }
                            let sagjerk = new Map(data.Contents!.map((each) => each.Key!).map(k => [k, null]))

                            const newLs = sagjerk
                            const containList: string[] = []
                            for (const [element] of newLs) {
                                if (usedInforms.includes(element)) {
                                    containList.push(element)
                                    sagjerk.delete(element)
                                }
                            }
                            promisePool.add(async () => {
                                if (!config.deleteManual) {
                                    try {
                                        await justForDelete.send(
                                            new DeleteObjectsCommand({
                                                Bucket: bucketName,
                                                Delete: {
                                                    Objects: containList.map(Key => ({ Key })),
                                                },
                                            })
                                        )
                                    } catch (e) {
                                        logger("Failed to delete with DeleteObjectsCommand trying with DeleteObject", "info")
                                        try {
                                            await Promise.all(containList.map(async (key) => {
                                                await justForDelete.send(new DeleteObjectCommand({
                                                    Bucket: bucketName,
                                                    Key: key
                                                }))
                                            }))
                                        } catch (e) {
                                            logger(e as any, "error")
                                        }
                                    }
                                } else {
                                    try {
                                        await Promise.all(containList.map(async (key) => {
                                            await justForDelete.send(new DeleteObjectCommand({
                                                Bucket: bucketName,
                                                Key: key
                                            }))
                                        }))
                                    } catch (e) {
                                        logger(e as any, "error")
                                    }
                                }
                            })

                            try {
                                await Promise.all(sagjerk.entries().map(async ([key]) => {
                                    try {
                                        logger("heree")
                                        const daljerk = await s32.send(new GetObjectCommand({
                                            Bucket: bucketName, Key: key
                                        }))
                                        const payload = Buffer.from(await daljerk.Body!.transformToByteArray())
                                        if (payload.byteLength > 1000) {
                                            logger("Received a big inform, this might be attack, dropping it", "error")
                                            return
                                        }
                                        logger(`inform${prefix}-${bufferToUuid(payload!.subarray(28, 44)!)}`, "info")
                                        callback(payload, prefix)
                                    } catch (e) {
                                        logger("Bad batch => \n" + e as any, "error")
                                    }
                                })).catch((e) => {
                                    logger("Problem in inner loop =>" + e as any, "error")
                                })
                            } catch (e) {
                                await new Promise(r => setTimeout(r, 500))
                                logger("Bad delete =>" + e as any, "error")
                            }

                            for (const [inform] of sagjerk)
                                usedInforms.push(inform)

                            if (usedInforms.length >= 10000) {
                                logger("Refreshing usedInforms collection", "info")
                                usedInforms = []
                            }
                        }
                    } catch (e) {
                        await new Promise(r => setTimeout(r, 500))
                        logger(e as any, "error")
                    }
                }
            }
        }))
    })

    if (mode != "s3" && config.pingAllT)
        setInterval(async () => {
            try {
                await conn!.ping()
            } catch (e) {
            }
        }, 10000)

    process.on('uncaughtException', (error) => {
        logger(`BIG ISSUE ${error.cause}:${error.message}:${error.name}`, "error")
        logger(error as any)
    })


    const finishCallback = async () => {
        if (mode == "http")
            return
        if (conn) {
            logger("Flushing all", "db")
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
}