const el = id => document.getElementById(id);
const labels = {
  AVAILABLE: 'Disponible', WATERING: 'En riego', LEAK: 'Fuga',
  OUT_OF_SERVICE: 'Fuera de servicio', DISCONNECTED: 'Desconectada'
};
let stations = [];
let selected;
let previous = null;
const number = new Intl.NumberFormat('es-ES', { maximumFractionDigits: 2 });
const measure = (value, unit) => value == null ? '—' : number.format(value) + ' ' + unit;

function showControls(id) {
  selected = id;
  el('station').textContent = 'Control de ' + id;
  el('command').reset();
  updateAmount();
  el('result').textContent = '';
  el('controls').showModal();
}

function render() {
  const query = el('filter').value.trim().toLocaleLowerCase('es');
  const body = document.createDocumentFragment();
  for (const ws of stations) {
    if (!(ws.id + ' ' + ws.location).toLocaleLowerCase('es').includes(query)) continue;
    const row = body.appendChild(document.createElement('tr'));
    const name = row.insertCell();
    name.textContent = ws.id;
    name.appendChild(document.createElement('small')).textContent = ws.location;
    const badge = row.insertCell().appendChild(document.createElement('span'));
    badge.className = 'badge ' + ws.status;
    badge.textContent = labels[ws.status] || ws.status;
    const weather = ws.weather;
    const climate = weather ? [measure(weather.temp_c, '°C'), weather.condition,
      weather.alert ? 'Alerta' : ''].filter(Boolean).join(' · ') : 'Sin datos';
    for (const text of [measure(ws.flow, 'L/min'), measure(ws.accumulated_volume, 'L'),
                        ws.operator || '—', climate]) row.insertCell().textContent = text;
    const button = row.insertCell().appendChild(document.createElement('button'));
    button.textContent = 'Gestionar';
    button.setAttribute('aria-label', 'Gestionar ' + ws.id);
    button.onclick = () => showControls(ws.id);
  }
  el('empty').hidden = body.childNodes.length > 0;
  el('empty').textContent = stations.length ? 'Sin coincidencias.' : 'Todavía no hay estaciones.';
  el('rows').replaceChildren(body);
  el('total').textContent = stations.length;
  el('active').textContent = stations.filter(ws => ws.status === 'WATERING').length;
  el('alerts').textContent = stations.filter(ws => ws.weather?.alert).length;
}

async function refresh() {
  try {
    const response = await fetch('/api/stations');
    if (!response.ok) throw new Error();
    const data = await response.json();
    if (!Array.isArray(data)) throw new Error();
    const current = JSON.stringify(data);
    if (previous !== current) {
      stations = data;
      render();
      previous = current;
    }
    el('sync').textContent = 'Actualizado · ' + new Date().toLocaleTimeString('es-ES');
  } catch {
    el('sync').textContent = previous === null ? 'Sin conexión con la API' : 'Sin conexión · últimos datos recibidos';
    if (previous === null) el('empty').textContent = 'Esperando conexión con API_Central…';
  } finally {
    setTimeout(refresh, 1000);
  }
}

function updateAmount() {
  const action = el('action').value;
  const usesValue = ['START', 'SET_FLOW'].includes(action);
  el('amount').hidden = !usesValue;
  el('value').disabled = !usesValue;
  el('value').step = action === 'START' ? '1' : '0.5';
  el('amount').querySelector('span').textContent = action === 'START' ? 'Duración (s)' : 'Caudal (L/min)';
}

el('filter').oninput = () => { if (previous !== null) render(); };
el('action').onchange = updateAmount;
el('close').onclick = () => el('controls').close();
el('command').onsubmit = async event => {
  event.preventDefault();
  const action = el('action').value;
  const payload = { ws_id: selected, action };
  if (action === 'START') payload.duration = el('value').valueAsNumber;
  if (action === 'SET_FLOW') payload.flow = el('value').valueAsNumber;
  el('submit').disabled = true;
  el('close').disabled = true;
  el('controls').oncancel = event => event.preventDefault();
  el('result').textContent = 'Enviando orden…';
  try {
    const response = await fetch('/api/action', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload)
    });
    const data = await response.json();
    el('result').textContent = data.msg || (response.ok ? 'Orden recibida.' : 'Orden rechazada.');
  } catch {
    el('result').textContent = 'No se pudo confirmar la orden.';
  } finally {
    el('submit').disabled = false;
    el('close').disabled = false;
    el('controls').oncancel = null;
  }
};
refresh();
