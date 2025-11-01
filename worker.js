// VLESS Worker untuk Cloudflare dengan fitur lengkap
// Mendukung WebSocket, CDN routing, proxy, dan komunikasi 2 arah

const UUID = '77c2358f-56fa-40e7-b45d-5bb6b7509f88'; // Ganti dengan UUID Anda
const PROXY_IP = ''; // Opsional: IP proxy eksternal

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      const host = request.headers.get('Host');
      
      // Handle WebSocket upgrade
      if (request.headers.get('Upgrade') === 'websocket') {
        return handleWebSocket(request);
      }
      
      // Handle HTTP request
      if (url.pathname === '/') {
        return new Response(getHomePage(), {
          headers: { 'Content-Type': 'text/html; charset=utf-8' }
        });
      }
      
      if (url.pathname === `/${UUID}`) {
        return handleVLESS(request);
      }
      
      return new Response('Not Found', { status: 404 });
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },
};

async function handleWebSocket(request) {
  const webSocketPair = new WebSocketPair();
  const [client, server] = Object.values(webSocketPair);
  
  server.accept();
  
  const earlyDataHeader = request.headers.get('sec-websocket-protocol') || '';
  const readableWebSocketStream = makeReadableWebSocketStream(server, earlyDataHeader);
  
  let remoteSocketWrapper = {
    value: null,
  };
  let udpStreamWrite = null;
  let isDNS = false;

  readableWebSocketStream.pipeTo(new WritableStream({
    async write(chunk, controller) {
      if (isDNS && udpStreamWrite) {
        return udpStreamWrite(chunk);
      }
      
      if (remoteSocketWrapper.value) {
        const writer = remoteSocketWrapper.value.writable.getWriter();
        await writer.write(chunk);
        writer.releaseLock();
        return;
      }

      const {
        hasError,
        message,
        addressType,
        portRemote = 443,
        addressRemote = '',
        rawDataIndex,
        vlessVersion = new Uint8Array([0, 0]),
        isUDP,
      } = processVlessHeader(chunk, UUID);
      
      if (hasError) {
        throw new Error(message);
      }
      
      if (isUDP) {
        if (portRemote === 53) {
          isDNS = true;
        } else {
          throw new Error('UDP proxy only enabled for DNS (port 53)');
        }
      }
      
      const vlessResponseHeader = new Uint8Array([vlessVersion[0], 0]);
      const rawClientData = chunk.slice(rawDataIndex);

      if (isDNS) {
        const { write } = await handleUDPOutbound(server, vlessResponseHeader);
        udpStreamWrite = write;
        udpStreamWrite(rawClientData);
        return;
      }
      
      handleTCPOutbound(remoteSocketWrapper, addressType, addressRemote, portRemote, rawClientData, server, vlessResponseHeader);
    },
    close() {
      console.log('readableWebSocketStream closed');
    },
    abort(reason) {
      console.log('readableWebSocketStream aborted', reason);
    },
  })).catch((err) => {
    console.error('readableWebSocketStream pipeTo error', err);
  });

  return new Response(null, {
    status: 101,
    webSocket: client,
  });
}

async function handleTCPOutbound(remoteSocketWrapper, addressType, addressRemote, portRemote, rawClientData, webSocket, vlessResponseHeader) {
  async function connectAndWrite(address, port) {
    const socketOptions = {
      port: port,
      host: address,
    };
    
    if (PROXY_IP) {
      socketOptions.proxy = {
        host: PROXY_IP,
        port: 443,
      };
    }
    
    const tcpSocket = connect(socketOptions);
    remoteSocketWrapper.value = tcpSocket;
    
    const writer = tcpSocket.writable.getWriter();
    await writer.write(rawClientData);
    writer.releaseLock();
    
    return tcpSocket;
  }

  async function retry() {
    const tcpSocket = await connectAndWrite(addressRemote, portRemote);
    
    tcpSocket.closed.catch(error => {
      console.error('TCP socket closed error:', error);
    }).finally(() => {
      safeCloseWebSocket(webSocket);
    });
    
    remoteSocketToWS(tcpSocket, webSocket, vlessResponseHeader, null);
  }

  await retry();
}

async function handleUDPOutbound(webSocket, vlessResponseHeader) {
  let isVlessHeaderSent = false;
  const transformStream = new TransformStream({
    start(controller) {},
    transform(chunk, controller) {
      for (let index = 0; index < chunk.byteLength;) {
        const lengthBuffer = chunk.slice(index, index + 2);
        const udpPakcetLength = new DataView(lengthBuffer).getUint16(0);
        const udpData = new Uint8Array(
          chunk.slice(index + 2, index + 2 + udpPakcetLength)
        );
        index = index + 2 + udpPakcetLength;
        controller.enqueue(udpData);
      }
    },
    flush(controller) {},
  });

  transformStream.readable.pipeTo(new WritableStream({
    async write(chunk) {
      const resp = await fetch('https://1.1.1.1/dns-query', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/dns-message',
        },
        body: chunk,
      });
      
      const dnsQueryResult = await resp.arrayBuffer();
      const udpSize = dnsQueryResult.byteLength;
      const udpSizeBuffer = new Uint8Array([(udpSize >> 8) & 0xff, udpSize & 0xff]);
      
      if (webSocket.readyState === WebSocket.READY_STATE_OPEN) {
        if (isVlessHeaderSent) {
          webSocket.send(await new Blob([udpSizeBuffer, dnsQueryResult]).arrayBuffer());
        } else {
          webSocket.send(await new Blob([vlessResponseHeader, udpSizeBuffer, dnsQueryResult]).arrayBuffer());
          isVlessHeaderSent = true;
        }
      }
    }
  })).catch(error => {
    console.error('DNS query error:', error);
  });

  const writer = transformStream.writable.getWriter();
  
  return {
    write(chunk) {
      writer.write(chunk);
    }
  };
}

async function handleVLESS(request) {
  const url = new URL(request.url);
  const searchParams = url.searchParams;
  
  const vlessConfig = {
    uuid: UUID,
    host: request.headers.get('Host'),
    path: `/${UUID}`,
    tls: url.protocol === 'https:' ? 'tls' : '',
  };
  
  const vlessURL = `vless://<span class="math-inline" data-latex="%7BvlessConfig.uuid%7D%40">{vlessConfig.uuid}@</span>{vlessConfig.host}:443?encryption=none&security=tls&type=ws&host=<span class="math-inline" data-latex="%7BvlessConfig.host%7D%26path%3D">{vlessConfig.host}&path=</span>{encodeURIComponent(vlessConfig.path)}#VLESS-WS-${vlessConfig.host}`;
  
  return new Response(getConfigPage(vlessURL), {
    headers: { 'Content-Type': 'text/html; charset=utf-8' }
  });
}

function makeReadableWebSocketStream(webSocketServer, earlyDataHeader) {
  let readableStreamCancel = false;
  const stream = new ReadableStream({
    start(controller) {
      webSocketServer.addEventListener('message', (event) => {
        if (readableStreamCancel) {
          return;
        }
        const message = event.data;
        controller.enqueue(message);
      });
      
      webSocketServer.addEventListener('close', () => {
        safeCloseWebSocket(webSocketServer);
        if (readableStreamCancel) {
          return;
        }
        controller.close();
      });
      
      webSocketServer.addEventListener('error', (err) => {
        console.error('WebSocket server error:', err);
        controller.error(err);
      });
      
      const { earlyData, error } = base64ToArrayBuffer(earlyDataHeader);
      if (error) {
        controller.error(error);
      } else if (earlyData) {
        controller.enqueue(earlyData);
      }
    },
    
    pull(controller) {},
    
    cancel(reason) {
      if (readableStreamCancel) {
        return;
      }
      readableStreamCancel = true;
      safeCloseWebSocket(webSocketServer);
    }
  });
  
  return stream;
}

function processVlessHeader(vlessBuffer, userID) {
  if (vlessBuffer.byteLength < 24) {
    return {
      hasError: true,
      message: 'Invalid data length',
    };
  }
  
  const version = new Uint8Array(vlessBuffer.slice(0, 1));
  let isValidUser = false;
  let isUDP = false;
  
  const slicedBuffer = new Uint8Array(vlessBuffer.slice(1, 17));
  const slicedBufferString = stringify(slicedBuffer);
  
  const uuids = userID.includes(',') ? userID.split(',') : [userID];
  
  const checkUUID = (uuid) => {
    const userIDArray = uuid.replace(/-/g, '').match(/.{2}/g).map(hex => parseInt(hex, 16));
    const userIDBuffer = new Uint8Array(userIDArray);
    return slicedBufferString === stringify(userIDBuffer);
  };
  
  isValidUser = uuids.some(checkUUID);
  
  if (!isValidUser) {
    return {
      hasError: true,
      message: 'Invalid user',
    };
  }
  
  const optLength = new Uint8Array(vlessBuffer.slice(17, 18))[0];
  
  const command = new Uint8Array(
    vlessBuffer.slice(18 + optLength, 18 + optLength + 1)
  )[0];
  
  if (command === 1) {
    isUDP = false;
  } else if (command === 2) {
    isUDP = true;
  } else {
    return {
      hasError: true,
      message: `Command ${command} is not supported`,
    };
  }
  
  const portIndex = 18 + optLength + 1;
  const portBuffer = vlessBuffer.slice(portIndex, portIndex + 2);
  const portRemote = new DataView(portBuffer).getUint16(0);
  
  let addressIndex = portIndex + 2;
  const addressBuffer = new Uint8Array(
    vlessBuffer.slice(addressIndex, addressIndex + 1)
  );
  
  const addressType = addressBuffer[0];
  let addressLength = 0;
  let addressValueIndex = addressIndex + 1;
  let addressValue = '';
  
  switch (addressType) {
    case 1:
      addressLength = 4;
      addressValue = new Uint8Array(
        vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength)
      ).join('.');
      break;
    case 2:
      addressLength = new Uint8Array(
        vlessBuffer.slice(addressValueIndex, addressValueIndex + 1)
      )[0];
      addressValueIndex += 1;
      addressValue = new TextDecoder().decode(
        vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength)
      );
      break;
    case 3:
      addressLength = 16;
      const dataView = new DataView(
        vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength)
      );
      const ipv6 = [];
      for (let i = 0; i < 8; i++) {
        ipv6.push(dataView.getUint16(i * 2).toString(16));
      }
      addressValue = ipv6.join(':');
      break;
    default:
      return {
        hasError: true,
        message: `Invalid addressType: ${addressType}`,
      };
  }
  
  if (!addressValue) {
    return {
      hasError: true,
      message: `addressValue is empty, addressType is ${addressType}`,
    };
  }
  
  return {
    hasError: false,
    addressRemote: addressValue,
    addressType,
    portRemote,
    rawDataIndex: addressValueIndex + addressLength,
    vlessVersion: version,
    isUDP,
  };
}

async function remoteSocketToWS(remoteSocket, webSocket, vlessResponseHeader, retry) {
  let remoteChunkCount = 0;
  let chunks = [];
  let vlessHeader = vlessResponseHeader;
  let hasIncomingData = false;
  
  await remoteSocket.readable
    .pipeTo(
      new WritableStream({
        start() {},
        async write(chunk, controller) {
          hasIncomingData = true;
          if (webSocket.readyState !== WebSocket.READY_STATE_OPEN) {
            controller.error('WebSocket is not open');
          }
          if (vlessHeader) {
            webSocket.send(await new Blob([vlessHeader, chunk]).arrayBuffer());
            vlessHeader = null;
          } else {
            webSocket.send(chunk);
          }
        },
        close() {
          console.log('Remote connection closed');
        },
        abort(reason) {
          console.error('Remote connection aborted:', reason);
        },
      })
    )
    .catch((error) => {
      console.error('Remote socket to WebSocket error:', error.stack || error);
      safeCloseWebSocket(webSocket);
    });
  
  if (hasIncomingData === false && retry) {
    console.log('No incoming data, retrying');
    retry();
  }
}

function base64ToArrayBuffer(base64Str) {
  if (!base64Str) {
    return { earlyData: null, error: null };
  }
  try {
    base64Str = base64Str.replace(/-/g, '+').replace(/_/g, '/');
    const decode = atob(base64Str);
    const arryBuffer = Uint8Array.from(decode, (c) => c.charCodeAt(0));
    return { earlyData: arryBuffer.buffer, error: null };
  } catch (error) {
    return { earlyData: null, error };
  }
}

function safeCloseWebSocket(socket) {
  try {
    if (socket.readyState === WebSocket.READY_STATE_OPEN || socket.rea
