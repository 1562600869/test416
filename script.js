const SIGNALING_URL = 'ws://localhost:8765';
const CHUNK_SIZE = 64 * 1024;

let mode = 'sender';
let ws = null;
let pc = null;
let dataChannel = null;
let roomCode = '';
let selectedFiles = [];
let currentFileIndex = 0;
let currentChunkIndex = 0;
let totalChunks = 0;
let blobParts = [];
let currentFileInfo = null;
let transferState = {
    startTime: 0,
    bytesTransferred: 0,
    totalBytes: 0
};
let bufferLowPromise = null;
let bufferLowResolver = null;

const btnSender = document.getElementById('btn-sender');
const btnReceiver = document.getElementById('btn-receiver');
const senderPanel = document.getElementById('sender-panel');
const receiverPanel = document.getElementById('receiver-panel');
const fileInput = document.getElementById('file-input');
const fileCount = document.getElementById('file-count');
const fileQueue = document.getElementById('file-queue');
const btnCreateRoom = document.getElementById('btn-create-room');
const roomInfo = document.getElementById('room-info');
const roomCodeEl = document.getElementById('room-code');
const btnCopyRoom = document.getElementById('btn-copy-room');
const inputRoomCode = document.getElementById('input-room-code');
const btnJoinRoom = document.getElementById('btn-join-room');
const statusText = document.getElementById('status-text');
const progressCanvas = document.getElementById('progress-canvas');
const progressText = document.getElementById('progress-text');
const speedText = document.getElementById('speed-text');
const etaText = document.getElementById('eta-text');
const downloadArea = document.getElementById('download-area');

const ctx = progressCanvas.getContext('2d');

function init() {
    drawProgress(0);
    setupEventListeners();
}

function setupEventListeners() {
    btnSender.addEventListener('click', () => switchMode('sender'));
    btnReceiver.addEventListener('click', () => switchMode('receiver'));
    fileInput.addEventListener('change', handleFileSelect);
    btnCreateRoom.addEventListener('click', createRoom);
    btnCopyRoom.addEventListener('click', copyRoomCode);
    btnJoinRoom.addEventListener('click', joinRoom);
    inputRoomCode.addEventListener('input', (e) => {
        e.target.value = e.target.value.toUpperCase().slice(0, 6);
    });
}

function switchMode(newMode) {
    mode = newMode;
    btnSender.classList.toggle('active', mode === 'sender');
    btnReceiver.classList.toggle('active', mode === 'receiver');
    senderPanel.style.display = mode === 'sender' ? 'block' : 'none';
    receiverPanel.style.display = mode === 'receiver' ? 'block' : 'none';
    resetTransfer();
}

function handleFileSelect(e) {
    selectedFiles = Array.from(e.target.files);
    fileCount.textContent = `已选择 ${selectedFiles.length} 个文件`;
    renderFileQueue();
}

function renderFileQueue() {
    fileQueue.innerHTML = '';
    selectedFiles.forEach((file, index) => {
        const item = document.createElement('div');
        item.className = 'queue-item';
        item.innerHTML = `
            <span>${file.name} (${formatSize(file.size)})</span>
            <button class="remove-btn" data-index="${index}">移除</button>
        `;
        fileQueue.appendChild(item);
    });
    fileQueue.querySelectorAll('.remove-btn').forEach(btn => {
        btn.addEventListener('click', (e) => {
            const idx = parseInt(e.target.dataset.index);
            selectedFiles.splice(idx, 1);
            fileCount.textContent = `已选择 ${selectedFiles.length} 个文件`;
            renderFileQueue();
        });
    });
}

function generateRoomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let code = '';
    for (let i = 0; i < 6; i++) {
        code += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return code;
}

function createRoom() {
    if (selectedFiles.length === 0) {
        alert('请先选择文件');
        return;
    }
    roomCode = generateRoomCode();
    roomCodeEl.textContent = roomCode;
    roomInfo.style.display = 'flex';
    connectSignaling(roomCode, 'sender');
}

function joinRoom() {
    roomCode = inputRoomCode.value.trim().toUpperCase();
    if (roomCode.length !== 6) {
        alert('请输入6位房间码');
        return;
    }
    connectSignaling(roomCode, 'receiver');
}

function copyRoomCode() {
    navigator.clipboard.writeText(roomCode).then(() => {
        btnCopyRoom.textContent = '已复制';
        setTimeout(() => btnCopyRoom.textContent = '复制', 2000);
    });
}

function connectSignaling(room, role) {
    ws = new WebSocket(`${SIGNALING_URL}?room=${room}`);
    ws.onopen = () => {
        setStatus('已连接到信令服务器');
        if (role === 'sender') {
            setStatus('等待接收端加入...');
        }
    };
    ws.onmessage = handleSignalingMessage;
    ws.onclose = () => {
        setStatus('信令连接已断开');
    };
    ws.onerror = () => {
        setStatus('信令连接错误');
    };
}

function handleSignalingMessage(e) {
    const msg = JSON.parse(e.data);
    switch (msg.type) {
        case 'peer_connected':
            setStatus('接收端已加入，开始建立连接...');
            createPeerConnection('sender');
            createOffer();
            break;
        case 'offer':
            setStatus('收到发送端连接请求...');
            createPeerConnection('receiver');
            handleOffer(msg.sdp);
            break;
        case 'answer':
            setStatus('连接建立中...');
            handleAnswer(msg.sdp);
            break;
        case 'candidate':
            if (pc) {
                pc.addIceCandidate(new RTCIceCandidate(msg.candidate));
            }
            break;
        case 'peer_disconnected':
            setStatus('对方已断开连接');
            if (dataChannel) {
                dataChannel.close();
            }
            break;
        case 'error':
            alert(msg.message);
            break;
    }
}

function createPeerConnection(role) {
    const config = {
        iceServers: [
            { urls: 'stun:stun.l.google.com:19302' },
            { urls: 'stun:stun1.l.google.com:19302' }
        ]
    };
    pc = new RTCPeerConnection(config);
    pc.onicecandidate = (e) => {
        if (e.candidate && ws) {
            ws.send(JSON.stringify({
                type: 'candidate',
                candidate: e.candidate
            }));
        }
    };
    pc.onconnectionstatechange = () => {
        setStatus(`连接状态: ${pc.connectionState}`);
        if (pc.connectionState === 'connected') {
            setStatus('P2P连接已建立');
            if (role === 'sender') {
                startFileTransfer();
            }
        } else if (pc.connectionState === 'failed' || pc.connectionState === 'disconnected') {
            setStatus('连接断开，可以尝试重新连接');
        }
    };
    if (role === 'receiver') {
        pc.ondatachannel = (e) => {
            dataChannel = e.channel;
            setupDataChannel();
        };
    } else {
        dataChannel = pc.createDataChannel('fileTransfer', {
            ordered: true,
            maxRetransmits: 3
        });
        setupDataChannel();
    }
}

function setupDataChannel() {
    dataChannel.bufferedAmountLowThreshold = 4 * CHUNK_SIZE;
    dataChannel.onopen = () => {
        setStatus('DataChannel已打开');
    };
    dataChannel.onmessage = handleDataChannelMessage;
    dataChannel.onbufferedamountlow = () => {
        if (bufferLowResolver) {
            bufferLowResolver();
            bufferLowResolver = null;
            bufferLowPromise = null;
        }
    };
    dataChannel.onclose = () => {
        setStatus('DataChannel已关闭');
        if (bufferLowResolver) {
            bufferLowResolver();
            bufferLowResolver = null;
            bufferLowPromise = null;
        }
    };
    dataChannel.onerror = (e) => {
        console.error('DataChannel error:', e);
    };
    dataChannel.binaryType = 'arraybuffer';
}

async function createOffer() {
    try {
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);
        ws.send(JSON.stringify({
            type: 'offer',
            sdp: offer
        }));
    } catch (err) {
        console.error('Offer error:', err);
    }
}

async function handleOffer(sdp) {
    try {
        await pc.setRemoteDescription(new RTCSessionDescription(sdp));
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        ws.send(JSON.stringify({
            type: 'answer',
            sdp: answer
        }));
    } catch (err) {
        console.error('Handle offer error:', err);
    }
}

async function handleAnswer(sdp) {
    try {
        await pc.setRemoteDescription(new RTCSessionDescription(sdp));
    } catch (err) {
        console.error('Handle answer error:', err);
    }
}

function startFileTransfer() {
    if (selectedFiles.length === 0) return;
    currentFileIndex = 0;
    transferState.totalBytes = selectedFiles.reduce((sum, f) => sum + f.size, 0);
    transferState.bytesTransferred = 0;
    transferState.startTime = Date.now();
    sendNextFile();
}

function sendNextFile() {
    if (currentFileIndex >= selectedFiles.length) {
        sendControlMessage({ type: 'transfer_complete' });
        setStatus('所有文件传输完成！');
        return;
    }
    const file = selectedFiles[currentFileIndex];
    totalChunks = Math.ceil(file.size / CHUNK_SIZE);
    currentChunkIndex = 0;
    currentFileInfo = {
        name: file.name,
        size: file.size,
        type: file.type,
        totalChunks: totalChunks
    };
    sendControlMessage({
        type: 'file_info',
        name: file.name,
        size: file.size,
        type: file.type,
        totalChunks: totalChunks
    });
    setStatus(`正在发送: ${file.name} (${formatSize(file.size)})`);
    requestResumeInfo();
}

function requestResumeInfo() {
    sendControlMessage({ type: 'request_resume', fileName: currentFileInfo.name });
}

function sendControlMessage(msg) {
    if (dataChannel && dataChannel.readyState === 'open') {
        dataChannel.send(JSON.stringify({ control: true, ...msg }));
    }
}

function waitForBufferLow() {
    if (dataChannel.bufferedAmount <= dataChannel.bufferedAmountLowThreshold) {
        return Promise.resolve();
    }
    if (!bufferLowPromise) {
        bufferLowPromise = new Promise(resolve => {
            bufferLowResolver = resolve;
        });
    }
    return bufferLowPromise;
}

async function sendChunks() {
    const file = selectedFiles[currentFileIndex];
    while (currentChunkIndex < totalChunks) {
        if (dataChannel.readyState !== 'open') {
            setStatus('连接断开，等待重连...');
            return;
        }
        await waitForBufferLow();
        if (dataChannel.readyState !== 'open') {
            setStatus('连接断开，等待重连...');
            return;
        }
        const start = currentChunkIndex * CHUNK_SIZE;
        const end = Math.min(start + CHUNK_SIZE, file.size);
        const chunk = await readFileChunk(file, start, end);
        const header = new Uint8Array(9);
        header[0] = 0;
        new DataView(header.buffer, 1, 4).setUint32(0, currentChunkIndex, false);
        new DataView(header.buffer, 5, 4).setUint32(0, chunk.byteLength, false);
        const packet = new Uint8Array(header.length + chunk.byteLength);
        packet.set(header, 0);
        packet.set(new Uint8Array(chunk), header.length);
        dataChannel.send(packet.buffer);
        currentChunkIndex++;
        transferState.bytesTransferred += chunk.byteLength;
        updateProgress();
        await new Promise(r => setTimeout(r, 0));
    }
    sendControlMessage({ type: 'file_complete', fileName: file.name });
    currentFileIndex++;
    setTimeout(sendNextFile, 500);
}

function readFileChunk(file, start, end) {
    return new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(reader.result);
        reader.onerror = reject;
        reader.readAsArrayBuffer(file.slice(start, end));
    });
}

function handleDataChannelMessage(e) {
    if (typeof e.data === 'string') {
        const msg = JSON.parse(e.data);
        if (msg.control) {
            handleControlMessage(msg);
        }
    } else if (e.data instanceof ArrayBuffer) {
        handleChunkData(e.data);
    }
}

function handleControlMessage(msg) {
    switch (msg.type) {
        case 'file_info':
            currentFileInfo = {
                name: msg.name,
                size: msg.size,
                type: msg.type,
                totalChunks: msg.totalChunks
            };
            totalChunks = msg.totalChunks;
            blobParts = [];
            currentChunkIndex = 0;
            transferState.startTime = Date.now();
            transferState.bytesTransferred = 0;
            transferState.totalBytes = msg.size;
            setStatus(`正在接收: ${msg.name} (${formatSize(msg.size)})`);
            break;
        case 'request_resume':
            const resumeInfo = getResumeInfo(msg.fileName);
            sendControlMessage({
                type: 'resume_info',
                fileName: msg.fileName,
                receivedChunks: Array.from(resumeInfo.receivedIndices)
            });
            break;
        case 'resume_info':
            if (currentFileInfo && currentFileInfo.name === msg.fileName) {
                const received = new Set(msg.receivedChunks || []);
                while (received.has(currentChunkIndex) && currentChunkIndex < totalChunks) {
                    currentChunkIndex++;
                    transferState.bytesTransferred += CHUNK_SIZE;
                }
                updateProgress();
            }
            sendChunks();
            break;
        case 'file_complete':
            assembleFile();
            break;
        case 'transfer_complete':
            setStatus('所有文件接收完成！');
            break;
    }
}

function handleChunkData(data) {
    const view = new DataView(data);
    const isControl = view.getUint8(0);
    if (isControl === 0) {
        const chunkIndex = view.getUint32(1, false);
        const chunkSize = view.getUint32(5, false);
        const chunkData = new Uint8Array(data, 9, chunkSize);
        blobParts.push(chunkData);
        transferState.bytesTransferred += chunkSize;
        updateProgress();
    }
}

function saveReceivedChunk(fileName, chunkIndex, chunkData) {
    try {
        const key = `p2p_resume_${fileName}_${chunkIndex}`;
        localStorage.setItem(key, btoa(String.fromCharCode.apply(null, chunkData)));
    } catch (e) {
    }
}

function getResumeInfo(fileName) {
    const receivedIndices = new Set();
    try {
        const prefix = `p2p_resume_${fileName}_`;
        for (let i = 0; i < localStorage.length; i++) {
            const key = localStorage.key(i);
            if (key && key.startsWith(prefix)) {
                const idx = parseInt(key.substring(prefix.length));
                if (!isNaN(idx)) {
                    receivedIndices.add(idx);
                }
            }
        }
    } catch (e) {
    }
    return { receivedIndices };
}

function clearResumeData(fileName) {
    try {
        const prefix = `p2p_resume_${fileName}_`;
        const keysToRemove = [];
        for (let i = 0; i < localStorage.length; i++) {
            const key = localStorage.key(i);
            if (key && key.startsWith(prefix)) {
                keysToRemove.push(key);
            }
        }
        keysToRemove.forEach(k => localStorage.removeItem(k));
    } catch (e) {
    }
}

function assembleFile() {
    if (!currentFileInfo) return;
    const blob = new Blob(blobParts, { type: currentFileInfo.type || 'application/octet-stream' });
    addDownloadLink(blob, currentFileInfo.name);
    blobParts = [];
    setStatus(`文件接收完成: ${currentFileInfo.name}`);
}

function addDownloadLink(blob, fileName) {
    const item = document.createElement('div');
    item.className = 'download-item';
    const url = URL.createObjectURL(blob);
    item.innerHTML = `
        <span>${fileName} (${formatSize(blob.size)})</span>
        <a href="${url}" download="${fileName}">下载</a>
    `;
    downloadArea.appendChild(item);
}

function updateProgress() {
    const total = transferState.totalBytes;
    const transferred = transferState.bytesTransferred;
    const progress = total > 0 ? Math.min(transferred / total, 1) : 0;
    drawProgress(progress);
    progressText.textContent = `${Math.round(progress * 100)}%`;
    const elapsed = (Date.now() - transferState.startTime) / 1000;
    if (elapsed > 0) {
        const speed = transferred / elapsed;
        speedText.textContent = `${formatSize(speed)}/s`;
        const remaining = (total - transferred) / speed;
        if (isFinite(remaining) && remaining > 0) {
            const mins = Math.floor(remaining / 60);
            const secs = Math.floor(remaining % 60);
            etaText.textContent = `剩余 ${mins}:${secs.toString().padStart(2, '0')}`;
        } else {
            etaText.textContent = '剩余 --:--';
        }
    }
}

function drawProgress(progress) {
    const w = progressCanvas.width;
    const h = progressCanvas.height;
    ctx.clearRect(0, 0, w, h);
    const barX = 40;
    const barY = h / 2 - 25;
    const barW = w - 80;
    const barH = 50;
    ctx.fillStyle = '#e0e0e0';
    roundRect(ctx, barX, barY, barW, barH, 10);
    ctx.fill();
    const gradient = ctx.createLinearGradient(barX, barY, barX, barY + barH);
    gradient.addColorStop(0, '#667eea');
    gradient.addColorStop(1, '#764ba2');
    ctx.fillStyle = gradient;
    roundRect(ctx, barX, barY, barW * progress, barH, 10);
    ctx.fill();
    ctx.strokeStyle = '#333';
    ctx.lineWidth = 2;
    roundRect(ctx, barX, barY, barW, barH, 10);
    ctx.stroke();
}

function roundRect(ctx, x, y, w, h, r) {
    ctx.beginPath();
    ctx.moveTo(x + r, y);
    ctx.lineTo(x + w - r, y);
    ctx.quadraticCurveTo(x + w, y, x + w, y + r);
    ctx.lineTo(x + w, y + h - r);
    ctx.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
    ctx.lineTo(x + r, y + h);
    ctx.quadraticCurveTo(x, y + h, x, y + h - r);
    ctx.lineTo(x, y + r);
    ctx.quadraticCurveTo(x, y, x + r, y);
    ctx.closePath();
}

function formatSize(bytes) {
    if (bytes < 1024) return bytes + ' B';
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(2) + ' KB';
    if (bytes < 1024 * 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(2) + ' MB';
    return (bytes / (1024 * 1024 * 1024)).toFixed(2) + ' GB';
}

function setStatus(text) {
    statusText.textContent = text;
}

function resetTransfer() {
    if (ws) {
        ws.close();
        ws = null;
    }
    if (pc) {
        pc.close();
        pc = null;
    }
    if (dataChannel) {
        dataChannel.close();
        dataChannel = null;
    }
    roomCode = '';
    selectedFiles = [];
    currentFileIndex = 0;
    currentChunkIndex = 0;
    blobParts = [];
    currentFileInfo = null;
    transferState = { startTime: 0, bytesTransferred: 0, totalBytes: 0 };
    bufferLowPromise = null;
    bufferLowResolver = null;
    roomInfo.style.display = 'none';
    inputRoomCode.value = '';
    fileCount.textContent = '未选择文件';
    fileQueue.innerHTML = '';
    fileInput.value = '';
    drawProgress(0);
    progressText.textContent = '0%';
    speedText.textContent = '0 MB/s';
    etaText.textContent = '剩余 --:--';
    setStatus('等待操作...');
}

init();
