# Virtual Private Network over Redis/S3 Object Storage/CDN
This is a really simple VPN that uses Redis or AWS S3 Object storage as message bus and routes your traffic through your VPN server with it. It also have http mode, which is assumed you use a cdn for routing it.

# Description
It's a socks5 proxy (client), It supports TCP/UDP with Ipv4 now, In future i will add Ipv6 too if this gets famous.
You can have "s3" and "redis" modes for now, I made this for personal use, but as described in bottom
It can be used in production obviously because its cryptographically safe

# Important
For backpressure and authentication you should use an api like this [https://github.com/Shayegan8/secap](https://github.com/Shayegan8/secap)
I didn't care about this much, so you should make backpressure yourself which can be made up with a simple number and connection closing anyway, but authentication is kinda fine

# More Important
http mode is not ready yet, its data channel were tested in old commits, maybe i remove it because its not
Anything special, but other modes are really fine it has forward secrecy, replay attack protection with iv of course ivs cant collide, I use increment technique for iv, provider cant access anydata of yours, it just can block connections
Also in redis mode whenever you exit, it flushes out your db for NOW, i will make a logic like s3 cleanup for it

# VERY VERY Important
If somehow your hkdfSHA256 gets leaked, well its not a guessable thing but if its get leaked your connection can be hijacked easily in client side, its like tls key leak
Of course they keep it in a place to not be leaked you know? It shouldn't be rotated anyway cause it shouldn't be transmitted too, Tt shouldn't be leaked in first place, If i add an asymmetric signing/verification after it they can dos it, with authentication api even without it, no one can fuck this except people have hands on our message buses (like provider)

# How it works?
For decreasing round trips i made this exchanger that runs every 5minute for client, and server accepts all handshakes all the time
Client makes a buffer, saves hmac of it, and sends it to server, server takes it, and send the hmac of the
Client buffer, alongside of its random buffer that server also generated hmac for it, client gets the hmac
Of its own buffer, it compares if it succeeds, it sends the hmac of server buffer alongside of its public key
If server compares and succeeds, it sends its own public key (all comparings are timing safe)
Then they both know their public key, so they can use diffieHellman function with the public key they know
And the private key, then they can use the diffleHellman output (ikm, Input Keying Material) for hkdf, also hkdf uses the hkdfSHA256 for its seed, so they know a symmetric key
For encrypting/decrypting inform packets, inform packets showing destination addresse, port, SOCKS5 ATYP, connection created public key (we call it cpk),
Then after this we need two other symmetric key, for our normal packets, and for iterator that manages bandwidth of normal packets, so we again use diffieHellman function with
Cpk we know and public key we exchanged in that 5minute interval which exchanges keys, both client and server do that and we have our connection safe.


# Exchange diagram
```mermaid
sequenceDiagram
    participant C as Client (SOCKS5 proxy)
    participant B as Message Bus (Redis / S3)
    participant S as VPN Server

    Note over C,S: Key exchange runs every 5 minutes

    C->>C: Generate random buffer B_c, compute HMAC(B_c)
    C->>B: Send B_c + HMAC(B_c)
    B->>S: Forward
    S->>S: Verify HMAC(B_c) (timing-safe)
    S->>S: Generate random buffer B_s, compute HMAC(B_s)
    S->>B: Send HMAC(B_c) + B_s + HMAC(B_s)
    B->>C: Forward
    C->>C: Verify HMAC(B_c) (timing-safe)
    C->>B: Send HMAC(B_s) + Client Public Key
    B->>S: Forward
    S->>S: Verify HMAC(B_s) (timing-safe)
    S->>B: Send Server Public Key
    B->>C: Forward
    Note over C,S: Both sides now have each other's public keys

    C->>C: DH(Client Private, Server Public) → IKM
    S->>S: DH(Server Private, Client Public) → IKM
    C->>C: HKDF(IKM, hmacSHA256 seed) → Symmetric Key
    S->>S: HKDF(IKM, hmacSHA256 seed) → Symmetric Key

    Note over C,S: Symmetric key encrypts/decrypts "inform" packets<br/>(destination address, port, SOCKS5 ATYP, Cpk)

    C->>C: Derive two additional keys from Cpk: Packet Key + Iterator Key
    S->>S: Derive the same two keys (SymmetricKey1 & SymmetricKeyACK) from Cpk
```

# Data flow
```mermaid
flowchart LR
    U[User application] -->|SOCKS5 / TCP| C[Client proxy]
    C -->|Encrypted packets| B[(Message Bus)]
    B -->|Encrypted packets| S[VPN Server]
    S -->|Plain traffic| T[Target host]
    T -->|Responses| S
    S -->|Encrypted responses| B
    B -->|Encrypted responses| C
    C -->|SOCKS5 responses| U

    subgraph Bus[Bus options]
        R[Redis]
        O[S3 / Object Storage / CDN]
    end
    B -.-> R
    B -.-> O
```

# About configuration
Well you can have many prefixes in your server, and each of them have a collections that contain connection properties, and each of them needs a hmacSHA256
For example if you have prefixes "0", "adwdadwad", you need to generate two random hmacSHA256 that a client proxy can know it, in hmacSHA256s field in server config
Put the hmacSHA256 index same as prefix indes, for example 0t index in prefixes is "0" and 0t index in hmacSHA256s should relate to the "0", it's a basic json array

# Installation
Generate a random 32byte sha and make it base64
```
openssl rand 32 | base64
```
Put this in hmacSHA256 key in your configs in both of your server and client config.json files
```
npm install
```
```
npm run dev
```
This runs client/server

Sample config.json that should be in current directory you run the proxy client
```
{
    "connstring": "redis url",
    "tls": "if you have tls enabled put your redis destination host here",
    "symmetricKey": "generate a 32 byte symmetric key and turn to hex",
    "mode": "s3 or redis",
    "secretKey": "if you use s3 you need your secret key",
    "accessKey": "you need access key for s3",
    "endpointUrl": "your s3 object storage url here",
    "zone": "the zone",
    "bucket": "and your bucket",
    "pathstyle": true, // Just if you want add the bucket name like a url path at the end
    "deleteManual": true, // If your endpoint dosent support DeleteObjects command you need this
    "minimalClient": true, // If you want a client dont restrict http calls and manage open sockets and etc or your provider dosent support new sdks you need this 
    "pingAllT": false, // some redis endpoints get timeout, i kept all redis connections alive however it might not help
    "prefix": "0", // this prefix should be in config of vpn server
    "hostname": "e.g cdn, your api destination",
    "logger": false,
    "delete": true,
    "hmacSHA256": "generated key explained above",
    "prefixes": [
        "0",
        "This is for deletion, in future we will have hmacSHA256s too, with a configuration wiring secap front api to this stations"
    ],
}
```

config.json sample for vpn server
```
{
    "connstring": "redis url",
    "tls": "if you have tls enabled put your redis destination host here",
    "symmetricKey": "generate a 32 byte symmetric key and turn to hex",
    "mode": "s3 or redis",
    "secretKey": "if you use s3 you need your secret key",
    "accessKey": "you need access key for s3",
    "endpointUrl": "your s3 object storage url here",
    "zone": "the zone",
    "bucket": "and your bucket",
    "pathstyle": true, // Just if you want add the bucket name like a url path at the end
    "deleteManual": true, // If your endpoint dosent support DeleteObjects command you need this
    "minimalClient": true, // If you want a client dont restrict http calls and manage open sockets and etc or your provider dosent support new sdks you need this,
    "pingAllT": false, // some redis endpoints get timeout, i kept all redis connections alive however it might not help
    "prefixes": [
        "0",
        "1"
    ],
    "logger": false,
    "delete": false,
    "hmacSHA256s": ["..."]
}
```

# On mobile
Well I use typescript 5.7 version in termux with **SocksTun** and it works well
Its really tough for using it in mobile because you have to compile Impit for yourself
QA:
- Is it fast?: well it depends on your **infrastructure**, if your server has a limit that cuts off chunks n by n, if your server has a slow network interface speed, if your redis or s3 responds slowly, all of these are factors, if you want something really fast, well your message buses should be fast, and so as your internet and so as your servers
- But redis and s3 have latency and blablabla: Well everything has latency idiot, the whole backend of every website has latency by everything they use what you mean anyway
- Do you use this repository for your daily?: Yes all the day and i have good **infrastructure** which all of them are really really cheap

MAYBE i add a mechanism that you can use both s3 and redis, like sending your chunks with redis database and getting them with s3 and backwards, maybe i add udp ip spoof tunneling

TODO:
- better logging
- Forward secrecy, replay attack protection, key exchanges for http mode
- Deletion logic for redis similar to s3 removing flushdb/flushall
- There's a fucking race thats fucks me from bottom so hard that I can't get away of thinking about in exactly the moment I don't wanna fucking code anymore, Problem is ok I send a request, then exchange interval comes in before reseting the waiter, it means theres a very very very short wall that i send a request with old symmetrickey, I hate this bug and I came with a solution that we send handshake after every n moment in normal requests but that would have the same race im fucking about, the only solution is making rtts longer which is also bad 