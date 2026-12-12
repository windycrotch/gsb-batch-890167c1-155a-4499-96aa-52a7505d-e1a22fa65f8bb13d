function connectViewer() {
    viewerCount = document.getElementById("viewer-count");
    viewerWs = new WebSocket(ViewerWebsocketAddr);

    viewerWs.onclose = function (evt) {
        console.log("websocket has closed");
        viewerCount.innerHTML = "0";
        setTimeout(function () {
            connectViewer();
        }, 1000);
    }

    viewerWs.onmessage = function (evt) {
        var d = parseInt(evt.data, 10)
        if (isNaN(d)) {
            return
        }
        viewerCount.innerHTML = d;
    }

    viewerWs.onerror = function (evt) {
        console.log("error: " + evt.data)
    } 
}

connectViewer();
