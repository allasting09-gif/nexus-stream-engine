let intervalId = null;

async function updateMetrics() {
    try {
        const res = await fetch('/api/v1/metrics');
        const data = await res.json();
        
        document.getElementById('rps').textContent = data.current_rps + ' RPS';
        document.getElementById('queue').textContent = data.queue_size.toLocaleString() + ' / 50k';
        document.getElementById('received').textContent = data.total_received.toLocaleString();
        document.getElementById('processed').textContent = data.total_processed.toLocaleString();

        let rpsPercent = Math.min((data.current_rps / 1500) * 100, 100);
        document.getElementById('rpsBar').style.width = rpsPercent + '%';

        let queuePercent = Math.min((data.queue_size / 50000) * 100, 100);
        document.getElementById('queueBar').style.width = queuePercent + '%';
    } catch (e) {}
}
setInterval(updateMetrics, 1000);

function startStressTest(amount) {
    if (intervalId) clearInterval(intervalId);
    
    let limit = amount / 10;
    intervalId = setInterval(() => {
        let k = limit;
        while (k > 0) {
            fetch('/api/v1/telemetry', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({
                    service_name: "auth_service",
                    event_type: "user_login",
                    execution_time_ms: Math.random() * 45
                })
            });
            k--;
        }
    }, 100);
}

function stopStressTest() {
    if (intervalId) {
        clearInterval(intervalId);
        intervalId = null;
    }
}
