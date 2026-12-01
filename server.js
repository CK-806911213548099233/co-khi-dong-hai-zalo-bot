/**
 * Zalo OA — Bot nhận đơn Cơ Khí Đông Hải + Hàng đợi FIFO
 * Chỉ dùng module built-in của Node.js (http, https, crypto, fs).
 * Không cần npm install. Chạy: node server.js
 *
 * Luồng nhận đơn theo từng bước (tiếng Việt):
 *  1. Chào khách, hỏi tên + số điện thoại
 *  2. Hỏi cần làm gì (gia công, hàn, cắt, tiện, phay, cửa sắt / cổng /
 *     lan can / kệ / chi tiết máy...)
 *  3. Hỏi kích thước / số lượng
 *  4. Hỏi ngày cần lấy
 *  5. Hỏi địa chỉ giao / lắp đặt
 *  6. Xác nhận tóm tắt đơn -> chốt đơn DH-xxx, xếp hàng đợi FIFO
 *
 * Mỗi đơn là một ticket: số đơn DH-001, DH-002..., thời gian đến,
 * tên khách, SĐT, nội dung đơn, trạng thái chờ / đang làm / đã xong.
 * Lưu vào orders.json. Tin nhắn chờ xử lý lưu vào queue.json.
 *
 * Kỹ thuật Zalo OA (giữ nguyên):
 *  - Webhook POST /webhook/zalo, trả HTTP 200 trong 2 giây rồi mới xử lý.
 *  - Verify chữ ký query ?mac=HMAC-SHA256(body, app_secret) và/hoặc
 *    header X-ZEvent-Signature mac=sha256(appId+data+timestamp+OAsecretKey).
 *  - Gửi tin Tư vấn POST https://openapi.zalo.me/v3.0/oa/message/cs
 *    (tối đa 2000 ký tự; chỉ gửi được khi khách tương tác trong 7 ngày
 *    gần nhất, miễn phí trong 48h).
 *  - Refresh token POST https://oauth.zaloapp.com/v4/oa/access_token
 *    (access token 3600s, refresh token 90 ngày), lưu vào token.json.
 *
 * Kỹ thuật Zalo Bot Creator (thêm ngày 2026-12-01, dùng chung luồng
 * nhận đơn và hàng đợi FIFO với OA):
 *  - Webhook POST /webhook/bot, trả HTTP 200 ngay rồi mới xử lý.
 *  - Verify header X-Bot-Api-Secret-Token bằng BOT_WEBHOOK_SECRET
 *    (Secret Token 8-256 ký tự đã đặt trong Bot Creator).
 *  - Nhận event message.text.received: message.text, message.chat.id
 *    (PRIVATE hoặc GROUP), message.from.display_name, message.message_id.
 *  - Gửi tin POST https://bot-api.zaloplatforms.com/bot<BOT_TOKEN>/sendMessage
 *    với {chat_id, text} (tối đa 2000 ký tự).
 *  - BOT_TOKEN và BOT_WEBHOOK_SECRET chỉ điền trong biến môi trường
 *    Render, KHÔNG gửi qua chat, KHÔNG commit vào repo.
 *
 * QUAN TRỌNG: Chỉ dùng cho Zalo OA chính thức. Không dùng cho tài khoản
 * Zalo cá nhân — Zalo không có API cho tài khoản cá nhân và cấm đăng nhập
 * bằng phần mềm bên thứ ba. Bot chỉ chạy được sau khi có OA + App + token.
 */
const http = require('http');
const https = require('https');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const DIR = __dirname;
const CONFIG_PATH = path.join(DIR, 'config.json');
const QUEUE_PATH = path.join(DIR, 'queue.json');
const ORDERS_PATH = path.join(DIR, 'orders.json');
const TOKEN_PATH = path.join(DIR, 'token.json');

// ---------- Config ----------
let config = {
  SHOP_NAME: 'Cơ Khí Đông Hải',
  OA_NAME: 'Cơ Khí Đông Hải',
  OA_ID: '',
  APP_ID: '',
  APP_SECRET: '',
  OA_ACCESS_TOKEN: '',
  OA_REFRESH_TOKEN: '',
  BOT_TOKEN: '',
  BOT_WEBHOOK_SECRET: '',
  OWNER_CHAT_ID: '',
  OWNER_PHONE: '0903394056',
  LOGO_URL: 'https://co-khi-dong-hai.onrender.com/logo.png',
  PORT: 3000,
  QUEUE_DELAY_MS: 2000,
  WORKING_START_MINUTES: 450, // 7:30
  WORKING_END_MINUTES: 1050, // 17:30
  WORKING_DAYS: 'Thứ 2 đến thứ 7',
  REPLY_TEMPLATES: {
    chao: 'Chào anh/chị, đây là Cơ Khí Đông Hải. Anh/chị cho em xin tên và số điện thoại để em lên đơn nhé.',
    hoi_ten_sdt: 'Anh/chị cho em xin tên và số điện thoại để em lên đơn nhé.',
    hoi_dich_vu: 'Anh/chị cần làm gì ạ? Nhắn số để chọn nhé:\n1. Gia công\n2. Hàn\n3. Cắt\n4. Tiện\n5. Phay\n6. Chi tiết máy\nHoặc nhắn tên công việc khác, ví dụ: làm cửa sắt / cổng / lan can / kệ...',
    hoi_kich_thuoc: 'Anh/chị cho em xin kích thước và số lượng nhé.',
    hoi_ngay: 'Anh/chị cần lấy vào ngày nào ạ? Nhắn số để chọn nhanh:\n1. Hôm nay\n2. Ngày mai\n3. Cuối tuần này\nHoặc nhắn ngày cụ thể, ví dụ: 05/12/2026.',
    hoi_dia_chi: 'Anh/chị cho em xin địa chỉ giao hàng / lắp đặt nhé.',
    mac_dinh: 'Cảm ơn anh/chị đã nhắn tin cho Cơ Khí Đông Hải!',
    hoa_don: 'Dạ, anh/chị gửi thông tin xuất hóa đơn (tên công ty, mã số thuế, địa chỉ, nội dung đơn hàng) qua email donghaibc@gmail.com giúp em nhé. Xưởng sẽ gửi hóa đơn qua email cho anh/chị ạ.',
    gui_don_email: 'Dạ được ạ. Anh/chị gửi đơn đặt hàng (tên, số điện thoại, công việc cần làm, kích thước/số lượng, ngày cần lấy, địa chỉ) qua email donghaibc@gmail.com giúp em nhé. Hoặc nhắn "1" để đặt đơn trực tiếp với bot cũng được ạ.',
    khong_hieu: 'Dạ, em chưa hiểu ý anh/chị. Em đã gửi tin này cho chủ xưởng anh Hà Đông Hải (0903394056), anh ấy sẽ trả lời anh/chị sớm ạ. Hoặc anh/chị nhắn trực tiếp cho chủ xưởng nhé: https://zalo.me/0903394056',
    gia: 'Dạ giá tùy kích thước, vật liệu và số lượng ạ.',
    gio_lam_viec: 'Xưởng làm việc từ 7:30 đến 17:30, thứ 2 đến thứ 7.',
    het_gio: 'Hiện tại đã ngoài giờ làm việc của xưởng (7:30 - 17:30, thứ 2 đến thứ 7).',
    xac_nhan: 'Em tóm tắt lại đơn của anh/chị nhé:\n{summary}\nAnh/chị kiểm tra giúp em, nhắn 1 nếu đúng để em chốt đơn, nhắn 2 nếu sai để em nhập lại ạ.',
    da_nhan_don: 'Em đã nhận đơn {order_no} của anh/chị rồi ạ.',
    huong_dan_len_don: 'Quy trình lên đơn của xưởng:\n1) Tên + số điện thoại\n2) Công việc cần làm\n3) Kích thước / số lượng\n4) Ngày cần lấy\n5) Địa chỉ giao / lắp đặt\nHoặc gửi đơn qua email: donghaibc@gmail.com',
    menu: 'Mục lục — anh/chị nhắn số để chọn nhé:\n0. Chat với trợ lý\n1. Đặt đơn mới\n2. Kiểm tra đơn của tôi\n3. Hỏi báo giá\n4. Giờ làm việc\n5. Địa chỉ / Liên hệ xưởng\n6. Hủy đơn đang nhập\n7. Không có mục cần tìm — gặp trực tiếp chủ xưởng\nNhắn "menu" bất cứ lúc nào để xem lại mục này.',
    help: 'Trợ giúp — các lệnh của bot Cơ Khí Đông Hải:\n/start — Bắt đầu, chào bot\n/menu — Hiện lại mục lục\n/help — Trợ giúp, xem các lệnh này\n/status — Xem trạng thái đơn của tôi và bot có đang chạy không\n/uptime — Xem bot đã chạy bao lâu\n/info — Xem thông tin đơn và thông tin xưởng\n/lienhe — Gặp trực tiếp chủ xưởng qua Zalo 0903394056\nHoặc nhắn số 0-7 trong mục lục để chọn nhanh nhé.',
  },
};
try {
  const raw = fs.readFileSync(CONFIG_PATH, 'utf8');
  config = { ...config, ...JSON.parse(raw) };
} catch (e) {
  console.warn('[config] Không đọc được config.json, dùng mặc định:', e.message);
}
const PORT = parseInt(process.env.PORT || config.PORT || 3000, 10);
const QUEUE_DELAY_MS = parseInt(process.env.QUEUE_DELAY_MS || config.QUEUE_DELAY_MS || 2000, 10);
const OA_ID = process.env.OA_ID || config.OA_ID || '';
const APP_ID = process.env.APP_ID || config.APP_ID || '';
const APP_SECRET = process.env.APP_SECRET || config.APP_SECRET || '';
const BOT_TOKEN = process.env.BOT_TOKEN || process.env.ZALO_BOT_TOKEN || config.BOT_TOKEN || '';
const BOT_WEBHOOK_SECRET = process.env.BOT_WEBHOOK_SECRET || process.env.ZALO_BOT_SECRET || config.BOT_WEBHOOK_SECRET || '';
const OWNER_CHAT_ID = process.env.OWNER_CHAT_ID || config.OWNER_CHAT_ID || '';
const OWNER_PHONE = config.OWNER_PHONE || '0903394056';
const LOGO_URL = process.env.LOGO_URL || config.LOGO_URL || 'https://co-khi-dong-hai.onrender.com/logo.png';
// Khóa để trợ lý Muse thao tác bot từ xa qua POST /admin/send.
// Chỉ nằm trong biến môi trường ADMIN_KEY trên Render, KHÔNG ghi vào file này hay GitHub.
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const SHOP_NAME = config.SHOP_NAME || 'Cơ Khí Đông Hải';
const isPlaceholder = (v) => !v || v === '' || v.startsWith('YOUR_') || v.startsWith('PASTE_');
const hasRealSecret = !isPlaceholder(APP_SECRET);
const hasRealAppId = !isPlaceholder(APP_ID);

// ---------- Giờ Việt Nam (Asia/Ho_Chi_Minh) ----------
// Máy chủ VPS/Render thường chạy giờ UTC, nên phải tính giờ theo VN.
function getVNTime() {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Ho_Chi_Minh',
    weekday: 'short', hour: 'numeric', minute: 'numeric', hour12: false,
  }).formatToParts(new Date());
  const get = (t) => { const p = parts.find((x) => x.type === t); return p ? p.value : ''; };
  const hour = parseInt(get('hour'), 10) % 24;
  const minute = parseInt(get('minute'), 10) || 0;
  const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
  return { hour, minute, totalMinutes: hour * 60 + minute, weekday: weekdayMap[get('weekday')] ?? 1 };
}
function isOutsideWorkingHours() {
  const vn = getVNTime();
  const start = config.WORKING_START_MINUTES ?? 450;
  const end = config.WORKING_END_MINUTES ?? 1050;
  if (vn.weekday === 0) return true; // Chủ nhật nghỉ
  return vn.totalMinutes < start || vn.totalMinutes >= end;
}

// ---------- Token (token.json) ----------
let tokenState = {
  access_token: process.env.OA_ACCESS_TOKEN || config.OA_ACCESS_TOKEN || '',
  refresh_token: process.env.OA_REFRESH_TOKEN || config.OA_REFRESH_TOKEN || '',
  expires_at: 0,
};
try {
  if (fs.existsSync(TOKEN_PATH)) tokenState = { ...tokenState, ...JSON.parse(fs.readFileSync(TOKEN_PATH, 'utf8')) };
} catch (e) { console.warn('[token] Không đọc được token.json:', e.message); }
function saveToken() {
  try { fs.writeFileSync(TOKEN_PATH, JSON.stringify(tokenState, null, 2), 'utf8'); }
  catch (e) { console.error('[token] Không lưu được token.json:', e.message); }
}
function hasRealToken() { return !isPlaceholder(tokenState.access_token); }
function hasBotToken() { return !isPlaceholder(BOT_TOKEN); }
function hasBotWebhookSecret() { return !isPlaceholder(BOT_WEBHOOK_SECRET); }

// ---------- Hàng đợi tin nhắn FIFO (queue.json) ----------
let queue = [];
try {
  if (fs.existsSync(QUEUE_PATH)) {
    const data = JSON.parse(fs.readFileSync(QUEUE_PATH, 'utf8'));
    queue = Array.isArray(data) ? data : data.queue || [];
  }
} catch (e) { console.warn('[queue] Không đọc được queue.json, bắt đầu hàng đợi mới:', e.message); queue = []; }
const seenMsgIds = new Set(queue.map((q) => q.msg_id).filter(Boolean));
function saveQueue() {
  try { fs.writeFileSync(QUEUE_PATH, JSON.stringify(queue, null, 2), 'utf8'); }
  catch (e) { console.error('[queue] Không lưu được queue.json:', e.message); }
}
function nextPosition() {
  if (queue.length === 0) return 1;
  return Math.max(...queue.map((q) => q.position || 0)) + 1;
}

// ---------- Danh bạ khách hàng (customers.json) ----------
// Mọi khách nhắn cho bot đều được lưu id (chat_id), tên hiển thị, lần nhắn gần nhất.
// Dùng cho /khach, /nhan, /cam, /tamcam, /bocam. Lưu ý: file này nằm trên đĩa
// Render gói miễn phí nên sẽ mất khi server khởi động lại / deploy lại.
const CUSTOMERS_PATH = path.join(DIR, 'customers.json');
let customers = [];
try {
  if (fs.existsSync(CUSTOMERS_PATH)) {
    const data = JSON.parse(fs.readFileSync(CUSTOMERS_PATH, 'utf8'));
    customers = Array.isArray(data) ? data : data.customers || [];
  }
} catch (e) { console.warn('[customers] Không đọc được customers.json:', e.message); customers = []; }
function saveCustomers() {
  try { fs.writeFileSync(CUSTOMERS_PATH, JSON.stringify(customers, null, 2), 'utf8'); }
  catch (e) { console.error('[customers] Không lưu được customers.json:', e.message); }
}
function normText(s) { return String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd'); }
function upsertCustomer(item) {
  const chatId = String(item.chat_id || item.user_id || '');
  // Không lưu chính chủ xưởng vào danh bạ khách
  if (!chatId || chatId === String(OWNER_CHAT_ID || '')) return null;
  const now = new Date().toISOString();
  let c = customers.find((x) => x.chat_id === chatId);
  if (!c) {
    c = { chat_id: chatId, display_name: item.display_name || '', first_seen: now, last_seen: now, message_count: 0, banned: false, ban_until: null, ban_reason: '' };
    customers.push(c);
  }
  if (item.display_name && !c.display_name) c.display_name = item.display_name;
  c.last_seen = now;
  c.message_count = (c.message_count || 0) + 1;
  saveCustomers();
  return c;
}
function customerName(c) {
  const order = orders.filter((o) => String(o.user_id) === c.chat_id && o.name).slice(-1)[0];
  return (order && order.name) || c.display_name || '(chưa rõ tên)';
}
function findCustomer(query) {
  const q = String(query || '').trim();
  if (!q) return [];
  const byId = customers.filter((c) => c.chat_id === q);
  if (byId.length) return byId;
  if (/^DH-\d+$/i.test(q)) {
    const o = orders.find((x) => x.order_no.toUpperCase() === q.toUpperCase());
    if (o) return customers.filter((c) => c.chat_id === String(o.user_id));
  }
  const nq = normText(q);
  return customers.filter((c) => normText(customerName(c)).includes(nq));
}

// ---------- Đơn hàng (orders.json) ----------
let orders = [];
try {
  if (fs.existsSync(ORDERS_PATH)) {
    const data = JSON.parse(fs.readFileSync(ORDERS_PATH, 'utf8'));
    orders = Array.isArray(data) ? data : data.orders || [];
  }
} catch (e) { console.warn('[orders] Không đọc được orders.json, bắt đầu danh sách đơn mới:', e.message); orders = []; }
function saveOrders() {
  try { fs.writeFileSync(ORDERS_PATH, JSON.stringify(orders, null, 2), 'utf8'); }
  catch (e) { console.error('[orders] Không lưu được orders.json:', e.message); }
}
function nextOrderNo() {
  let max = 0;
  for (const o of orders) {
    const m = String(o.order_no || '').match(/DH-(\d+)/);
    if (m) max = Math.max(max, parseInt(m[1], 10));
  }
  return `DH-${String(max + 1).padStart(3, '0')}`;
}
function findDraftOrder(userId) {
  return orders.find((o) => o.user_id === userId && o.status === 'dang_nhap');
}
function findLatestOrder(userId) {
  const list = orders.filter((o) => o.user_id === userId);
  return list.length ? list[list.length - 1] : null;
}
function waitingPosition(order) {
  // Vị trí trong hàng đợi các đơn đang chờ (status 'cho'), tính theo position
  const waiting = orders.filter((o) => o.status === 'cho').sort((a, b) => a.position - b.position);
  const idx = waiting.findIndex((o) => o.order_no === order.order_no);
  return idx >= 0 ? idx + 1 : order.position;
}
function buildSummary(order) {
  return [
    `Mã đơn: ${order.order_no}`,
    `Tên khách: ${order.name || '(chưa có)'}`,
    `SĐT: ${order.phone || '(chưa có)'}`,
    `Công việc: ${order.service || '(chưa có)'}`,
    `Kích thước / số lượng: ${order.size_qty || '(chưa có)'}`,
    `Ngày cần lấy: ${order.due_date || '(chưa có)'}`,
    `Địa chỉ giao / lắp đặt: ${order.address || '(chưa có)'}`,
  ].join('\n');
}
function fillTemplate(text, order) {
  return String(text || '')
    .replaceAll('{order_no}', order.order_no || '')
    .replaceAll('{queue_position}', String(waitingPosition(order)))
    .replaceAll('{summary}', buildSummary(order))
    .replaceAll('{shop}', SHOP_NAME);
}

// ---------- Verify chữ ký webhook ----------
function verifySignature(rawBody, url, headers) {
  if (!hasRealSecret) {
    console.warn('[verify] Chưa có APP_SECRET — chạy ở chế độ DEV, bỏ qua kiểm tra chữ ký. Điền APP_SECRET thật trước khi đưa lên production.');
    return { ok: true, mode: 'dev-no-secret' };
  }
  try {
    const parsedUrl = new URL(url, 'http://localhost');
    const macQuery = parsedUrl.searchParams.get('mac');
    if (macQuery) {
      const expected = crypto.createHmac('sha256', APP_SECRET).update(rawBody).digest('hex');
      const a = Buffer.from(macQuery);
      const b = Buffer.from(expected);
      if (a.length === b.length && crypto.timingSafeEqual(a, b)) return { ok: true, mode: 'query-mac-hmac' };
      return { ok: false, mode: 'query-mac-hmac', reason: 'mac query không khớp' };
    }
    const sigHeader = headers['x-zevent-signature'] || headers['x-zalo-signature'] || '';
    if (sigHeader) {
      const m = String(sigHeader).match(/mac=([a-f0-9]+)/i);
      if (m) {
        const mac = m[1];
        const ts = headers['x-zevent-timestamp'] || '';
        let bodyObj = {};
        try { bodyObj = JSON.parse(rawBody); } catch (_) {}
        const tsFromBody = bodyObj.timestamp ? String(bodyObj.timestamp) : ts;
        const candidates = [
          crypto.createHash('sha256').update(APP_ID + rawBody + tsFromBody + APP_SECRET).digest('hex'),
          crypto.createHash('sha256').update(APP_ID + rawBody + APP_SECRET).digest('hex'),
        ];
        if (candidates.includes(mac.toLowerCase())) return { ok: true, mode: 'header-sha256' };
        return { ok: false, mode: 'header-sha256', reason: 'mac header không khớp' };
      }
    }
    console.warn('[verify] Có APP_SECRET nhưng webhook không kèm chữ ký — vẫn nhận và ghi log cảnh báo.');
    return { ok: true, mode: 'no-signature-but-accepted-with-warning' };
  } catch (e) {
    console.warn('[verify] Lỗi kiểm tra chữ ký:', e.message);
    return { ok: true, mode: 'verify-error-accepted-with-warning' };
  }
}

// ---------- Chọn tin mẫu theo từ khóa (khi khách hỏi giá / giờ) ----------
function pickInfoTemplate(text) {
  const t = (text || '').toLowerCase();
  const templates = config.REPLY_TEMPLATES || {};
  if (/(giá|gia|bao nhiêu|bao nhieu|price|báo giá|bao gia)/.test(t)) return { key: 'gia', text: templates.gia };
  if (/(giờ|gio|mở cửa|mo cua|đóng cửa|dong cua|làm việc|lam viec|mấy giờ|may gio)/.test(t)) return { key: 'gio_lam_viec', text: templates.gio_lam_viec };
  if (/(chủ xưởng|chu xuong|ông chủ|ong chu|chủ cửa hàng|chu cua hang|chủ shop|ai là chủ|ai la chu|tên chủ|ten chu)/.test(t)) return { key: 'chu_xuong', text: 'Chủ xưởng Cơ Khí Đông Hải là anh Hà Đông Hải, điện thoại 0903394056.' };
  if (/(hóa đơn|hoa don|hoá đơn|xuất hóa đơn|xuat hoa don|vat|invoice|chứng từ|chung tu|hóa đơn đỏ|hoa don do)/.test(t)) return { key: 'hoa_don', text: templates.hoa_don };
  if (/(gửi đơn|gui don|đặt hàng qua email|dat hang qua email|gửi email|gui email|gửi qua email|gui qua email|đơn đặt hàng|don dat hang)/.test(t)) return { key: 'gui_don_email', text: templates.gui_don_email };
  if (/(đặt hàng|dat hang|đặt đơn|dat don|order|mua hàng|mua hang)/.test(t)) return { key: 'dat_hang', text: 'Dạ, anh/chị đặt hàng trực tiếp với bot bằng cách nhắn "1", bot sẽ hỏi từng bước để lên đơn ạ. Hoặc gửi đơn qua email donghaibc@gmail.com cũng được ạ.' };
  if (/(địa chỉ|dia chi|ở đâu|o dau|địa điểm|dia diem|liên hệ|lien he|số điện thoại xưởng|so dien thoai xuong)/.test(t)) return { key: 'dia_chi', text: 'Địa chỉ xưởng: 608 Lê Hồng Phong, P. Tân Đông Hiệp, TP. Hồ Chí Minh. Điện thoại: 0903394056. Email: donghaibc@gmail.com.' };
  return null;
}

// ---------- Mục lục chọn số (Zalo Bot API chỉ gửi được text, không có nút bấm như Telegram) ----------
// Khách nhắn "menu" / "/menu" / "/mucluc" hoặc số 1-6 để chọn, bot trả lời theo lựa chọn.
// Trả về null nếu tin nhắn không phải lựa chọn trong mục lục.
function handleMenuChoice(item) {
  const templates = config.REPLY_TEMPLATES || {};
  const text = (item.text || '').trim();
  const lower = text.toLowerCase();
  const userId = item.user_id;

  if (/^(\/menu|menu|mục lục|muc luc|\/mucluc)$/.test(lower)) {
    const firstTime = !findLatestOrder(userId);
    return { order_no: null, template_key: 'menu', replies: firstTime ? [templates.chao, templates.menu] : [templates.menu] };
  }
  // Chủ xưởng nhắn /dangky để lấy chat_id của mình, điền vào OWNER_CHAT_ID trên Render
  if (/^(\/dangky|dangky|\/mychatid|mychatid|\/admin|admin)$/.test(lower)) {
    const ownerId = getOwnerChatId();
    const myId = String(item.chat_id || item.user_id);
    if (ownerId && myId === String(ownerId)) {
      return { order_no: null, template_key: 'mac_dinh', replies: [`Bạn đã là chủ xưởng rồi. Bot sẽ gửi mọi tin nhắn của khách về chat này (Zalo ${OWNER_PHONE}).\nLệnh chủ xưởng: /gui DH-001 <tin nhắn> — gửi tin cho khách theo số đơn; /gui_anh DH-001 — gửi ảnh cho khách; /nhan <tên khách> <tin nhắn> — gửi tin cho khách theo tên; /khach — xem danh sách khách; /cam <tên khách> — cấm khách; /tamcam <tên khách> <số phút> — cấm tạm thời; /bocam <tên khách> — gỡ cấm.`] };
    }
    return { order_no: null, template_key: 'mac_dinh', replies: [`Chat ID của bạn là: ${myId}\nĐể bot gửi mọi tin nhắn của khách về cho bạn, hãy điền chat ID này vào biến môi trường OWNER_CHAT_ID trên Render (service co-khi-dong-hai > Environment), rồi bấm Save Changes. Số Zalo chủ xưởng: ${OWNER_PHONE}.`] };
  }
  // Chủ xưởng điều khiển bot gửi tin/ảnh cho khách theo số đơn: /gui DH-001 <tin nhắn>, /gui_anh DH-001
  // Chỉ chủ xưởng (chat_id đã đăng ký OWNER_CHAT_ID) mới dùng được.
  const guiMatch = text.match(/^\/(gui|gui_anh)\s+(DH-\d+)\s*(.*)$/i);
  if (guiMatch) {
    const ownerId = getOwnerChatId();
    const myId = String(item.chat_id || item.user_id);
    if (!ownerId || myId !== String(ownerId)) {
      return { order_no: null, template_key: 'mac_dinh', replies: ['Lệnh này chỉ chủ xưởng mới dùng được. Chủ xưởng nhắn /dangky để lấy chat ID, rồi điền vào OWNER_CHAT_ID trên Render trước nhé.'] };
    }
    const target = orders.find((o) => o.order_no.toUpperCase() === guiMatch[2].toUpperCase());
    if (!target) return { order_no: null, template_key: 'mac_dinh', replies: [`Không tìm thấy đơn ${guiMatch[2].toUpperCase()}.`] };
    if (guiMatch[1].toLowerCase() === 'gui_anh') {
      return { order_no: target.order_no, template_key: 'gui_anh', sendTo: { chatId: target.user_id, photoUrl: LOGO_URL, photoCaption: guiMatch[3] || 'Ảnh từ Cơ Khí Đông Hải gửi anh/chị xem ạ.' }, replies: [`Đã gửi ảnh cho khách của đơn ${target.order_no}.`] };
    }
    if (!guiMatch[3]) return { order_no: target.order_no, template_key: 'mac_dinh', replies: ['Anh nhắn theo dạng: /gui DH-001 <tin nhắn muốn gửi cho khách>'] };
    return { order_no: target.order_no, template_key: 'gui', sendTo: { chatId: target.user_id, text: guiMatch[3] }, replies: [`Đã gửi tin cho khách của đơn ${target.order_no}.`] };
  }
  // Chủ xưởng nhắn tin cho khách theo TÊN: /nhan <tên khách> <tin nhắn>
  // và xem danh sách khách: /khach [tên cần tìm]. Chỉ chủ xưởng mới dùng được.
  const nhanMatch = text.match(/^\/nhan\s+(.+)$/i);
  if (nhanMatch) {
    const ownerId = getOwnerChatId();
    const myId = String(item.chat_id || item.user_id);
    if (!ownerId || myId !== String(ownerId)) {
      return { order_no: null, template_key: 'mac_dinh', replies: ['Lệnh này chỉ chủ xưởng mới dùng được. Chủ xưởng nhắn /dangky để lấy chat ID, rồi điền vào OWNER_CHAT_ID trên Render trước nhé.'] };
    }
    const norm = (s) => String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
    const rest = nhanMatch[1].trim();
    // Tách tên khách và tin nhắn: tên là 1-3 từ đầu, còn lại là tin nhắn.
    // Khách tên có tối đa 3 từ (vd "Gia Minh", "Nguyễn Văn An"); tin nhắn là phần sau.
    const words = rest.split(/\s+/);
    let target = null;
    let msg = '';
    let nameQuery = '';
    for (let take = Math.min(3, words.length - 1); take >= 1; take--) {
      const q = words.slice(0, take).join(' ');
      const found = orders.filter((o) => o.name && norm(o.name).includes(norm(q)));
      if (found.length === 1) { target = found[0]; nameQuery = q; msg = words.slice(take).join(' '); break; }
      if (found.length > 1) {
        const list = found.slice(-5).map((o) => `${o.order_no} — ${o.name} — ${o.phone || 'chưa có SĐT'}`).join('\n');
        return { order_no: null, template_key: 'mac_dinh', replies: [`Có ${found.length} khách tên "${q}":\n${list}\nAnh nhắn /gui <số đơn> <tin nhắn> để gửi cho 1 khách nhé.`] };
      }
    }
    if (!target) return { order_no: null, template_key: 'mac_dinh', replies: [`Không tìm thấy khách nào tên "${rest}". Anh nhắn /khach để xem danh sách khách nhé.`] };
    if (!msg) return { order_no: target.order_no, template_key: 'mac_dinh', replies: [`Anh nhắn theo dạng: /nhan ${nameQuery} <tin nhắn muốn gửi cho khách>`] };
    return { order_no: target.order_no, template_key: 'gui', sendTo: { chatId: target.user_id, text: msg }, replies: [`Đã gửi tin cho ${target.name} (đơn ${target.order_no}).`] };
  }
  // Chủ xưởng xem danh sách khách (mọi khách đã nhắn cho bot đều được lưu id): /khach hoặc /khach <tên cần tìm>
  const khachMatch = text.match(/^\/khach(?:\s+(.+))?$/i);
  if (khachMatch) {
    const ownerId = getOwnerChatId();
    const myId = String(item.chat_id || item.user_id);
    if (!ownerId || myId !== String(ownerId)) {
      return { order_no: null, template_key: 'mac_dinh', replies: ['Lệnh này chỉ chủ xưởng mới dùng được.'] };
    }
    let list = customers.slice().sort((a, b) => (a.last_seen < b.last_seen ? 1 : -1));
    if (khachMatch[1]) list = list.filter((c) => normText(customerName(c)).includes(normText(khachMatch[1])) || c.chat_id === khachMatch[1]);
    if (!list.length) return { order_no: null, template_key: 'mac_dinh', replies: ['Chưa có khách nào.'] };
    const lines = list.slice(0, 10).map((c) => {
      const o = orders.filter((x) => String(x.user_id) === c.chat_id).slice(-1)[0];
      return `${customerName(c)} — ${o && o.phone ? o.phone : 'chưa có SĐT'} — ${o ? o.order_no : 'chưa có đơn'}${c.banned ? ' — ĐANG BỊ CẤM' : ''}`;
    }).join('\n');
    return { order_no: null, template_key: 'mac_dinh', replies: [`Danh sách khách:\n${lines}\nNhắn /nhan <tên khách> <tin nhắn> để gửi tin cho khách; /cam <tên khách> để cấm, /tamcam <tên khách> <số phút> để cấm tạm thời, /bocam <tên khách> để gỡ cấm.`] };
  }
  // Chủ xưởng cấm / gỡ cấm khách: /cam <tên/chat_id/DH-xxx> [lý do], /tamcam <tên> <số phút> [lý do], /bocam <tên/chat_id/DH-xxx>
  const camMatch = text.match(/^\/(cam|tamcam|bocam)\s+(.+)$/i);
  if (camMatch) {
    const ownerId = getOwnerChatId();
    const myId = String(item.chat_id || item.user_id);
    if (!ownerId || myId !== String(ownerId)) {
      return { order_no: null, template_key: 'mac_dinh', replies: ['Lệnh này chỉ chủ xưởng mới dùng được.'] };
    }
    const cmd = camMatch[1].toLowerCase();
    const rest = camMatch[2].trim();
    if (cmd === 'bocam') {
      const found = findCustomer(rest);
      if (!found.length) return { order_no: null, template_key: 'mac_dinh', replies: [`Không tìm thấy khách nào tên "${rest}".`] };
      if (found.length > 1) {
        const list = found.slice(0, 5).map((c) => `${customerName(c)} — ${c.chat_id}`).join('\n');
        return { order_no: null, template_key: 'mac_dinh', replies: [`Có ${found.length} khách khớp:\n${list}\nAnh nhắn /bocam <chat_id> để gỡ cấm 1 khách nhé.`] };
      }
      const c = found[0];
      c.banned = false; c.ban_until = null; c.ban_reason = '';
      saveCustomers();
      return { order_no: null, template_key: 'mac_dinh', replies: [`Đã gỡ cấm cho ${customerName(c)}.`] };
    }
    let minutes = 0;
    let query = rest;
    let reason = '';
    if (cmd === 'tamcam') {
      const m = rest.match(/^(.*?)\s+(\d+)(?:\s+(.*))?$/);
      if (!m || !parseInt(m[2], 10)) return { order_no: null, template_key: 'mac_dinh', replies: ['Anh nhắn theo dạng: /tamcam <tên khách> <số phút> [lý do], ví dụ: /tamcam Gia Minh 60'] };
      query = m[1]; minutes = parseInt(m[2], 10); reason = m[3] || '';
    }
    // Tìm khách theo tên dài nhất khớp trước (tên 1-3 từ), phần còn lại là lý do
    const words = query.split(/\s+/);
    let found = [];
    let nameQuery = query;
    for (let take = Math.min(3, words.length); take >= 1; take--) {
      const q = words.slice(0, take).join(' ');
      const f = findCustomer(q);
      if (f.length) { found = f; nameQuery = q; if (cmd === 'cam') reason = words.slice(take).join(' '); break; }
    }
    if (!found.length) return { order_no: null, template_key: 'mac_dinh', replies: [`Không tìm thấy khách nào tên "${query}". Anh nhắn /khach để xem danh sách khách nhé.`] };
    if (found.length > 1) {
      const list = found.slice(0, 5).map((c) => `${customerName(c)} — ${c.chat_id}`).join('\n');
      return { order_no: null, template_key: 'mac_dinh', replies: [`Có ${found.length} khách tên "${nameQuery}":\n${list}\nAnh nhắn /cam <chat_id> để cấm 1 khách nhé.`] };
    }
    const c = found[0];
    c.banned = true;
    c.ban_until = cmd === 'tamcam' ? new Date(Date.now() + minutes * 60000).toISOString() : null;
    c.ban_reason = reason;
    saveCustomers();
    return { order_no: null, template_key: 'mac_dinh', replies: [`Đã ${cmd === 'tamcam' ? `cấm tạm thời ${customerName(c)} trong ${minutes} phút` : `cấm ${customerName(c)}`}${reason ? ` (lý do: ${reason})` : ''}.`] };
  }
  // Lệnh gạch chéo kiểu Telegram: /start /help /status /uptime /info
  if (/^(\/start|start)$/.test(lower)) {
    return { order_no: null, template_key: 'chao', replies: [templates.chao, templates.menu] };
  }
  if (/^(\/help|help|trợ giúp|tro giup)$/.test(lower)) {
    const firstTime = !findLatestOrder(userId);
    return { order_no: null, template_key: 'help', replies: firstTime ? [templates.chao, templates.help] : [templates.help] };
  }
  if (/^(\/status|status|trạng thái|trang thai)$/.test(lower)) {
    const latest = findLatestOrder(userId);
    const uptimeMin = Math.floor(process.uptime() / 60);
    const botLine = `Bot đang chạy bình thường (đã chạy ${uptimeMin} phút).`;
    if (!latest) return { order_no: null, template_key: 'mac_dinh', replies: [botLine, 'Anh/chị chưa có đơn nào. Nhắn "1" để đặt đơn mới nhé.', templates.menu] };
    const statusText = latest.status === 'cho' ? `đang ở vị trí số ${waitingPosition(latest)} trong hàng đợi (đang chờ làm)` : latest.status === 'dang_lam' ? 'đang làm' : latest.status === 'da_xong' ? 'đã xong' : 'đang nhập thông tin, chưa chốt';
    return { order_no: latest.order_no, template_key: 'mac_dinh', replies: [botLine, `Đơn ${latest.order_no} của anh/chị ${statusText}.`, buildSummary(latest), templates.menu] };
  }
  if (/^(\/uptime|uptime)$/.test(lower)) {
    const sec = Math.floor(process.uptime());
    const h = Math.floor(sec / 3600); const m = Math.floor((sec % 3600) / 60); const s = sec % 60;
    return { order_no: null, template_key: 'mac_dinh', replies: [`Bot đã chạy được ${h} giờ ${m} phút ${s} giây, đang hoạt động bình thường ạ.`, templates.menu] };
  }
  if (/^(\/info|info|thông tin|thong tin)$/.test(lower)) {
    const latest = findLatestOrder(userId);
    const shopLine = 'Cơ Khí Đông Hải — gia công cơ khí, hàn, cắt, tiện, phay, chi tiết máy. Địa chỉ: 608 Lê Hồng Phong, P. Tân Đông Hiệp, TP. Hồ Chí Minh. Điện thoại: 0903394056. Giờ làm việc: 7:30-17:30, thứ 2 đến thứ 7.';
    if (!latest) return { order_no: null, template_key: 'mac_dinh', replies: [shopLine, 'Anh/chị chưa có đơn nào. Nhắn "1" để đặt đơn mới nhé.', templates.menu] };
    return { order_no: latest.order_no, template_key: 'mac_dinh', replies: [shopLine, buildSummary(latest), templates.menu] };
  }
  // Khách nhắn "xem ảnh" / "logo" -> bot gửi ảnh logo (do chủ xưởng điều khiển: ảnh lấy từ LOGO_URL)
  if (/^(xem ảnh|xem anh|ảnh|hình|logo|ảnh mẫu|anh mau|ảnh xưởng|anh xuong|xem logo)$/.test(lower)) {
    return { order_no: null, template_key: 'photo', photoUrl: LOGO_URL, photoCaption: 'Logo Cơ Khí Đông Hải — gia công cơ khí, hàn, cắt, tiện, phay, chi tiết máy theo yêu cầu.', replies: [templates.menu] };
  }
  // Mục 0: chat với trợ lý — khách trò chuyện tự do, tin được gửi cho trợ lý trả lời
  if (/^(0|chat với trợ lý|chat voi tro ly|trợ lý|tro ly|chat với bạn|chat voi ban|chat|trò chuyện|tro chuyen)$/.test(lower)) {
    const target = findDraftOrder(userId) || findLatestOrder(userId) || createOrder(userId);
    target.chat_mode = true;
    target.updated_at = new Date().toISOString();
    saveOrders();
    return { order_no: target.order_no, template_key: 'chat_tro_ly', replies: ['Dạ, anh/chị cứ nhắn tin ở đây, trợ lý của xưởng sẽ trò chuyện và trả lời anh/chị ạ. Anh/chị muốn đặt đơn thì nhắn "1" nhé.'] };
  }
  if (/^(1|đặt đơn|dat don|đơn mới|don moi)$/.test(lower)) {
    const existing = findDraftOrder(userId);
    if (existing) return { order_no: existing.order_no, template_key: 'hoi_ten_sdt', replies: [templates.hoi_ten_sdt] };
    const order = createOrder(userId);
    return { order_no: order.order_no, template_key: 'hoi_ten_sdt', replies: [templates.hoi_ten_sdt, templates.huong_dan_len_don] };
  }
  if (/^(2|kiểm tra đơn|kiem tra don|tra đơn|tra don|xem đơn|xem don|đơn của tôi|don cua toi|trạng thái đơn|trang thai don)$/.test(lower)) {
    const latest = findLatestOrder(userId);
    if (!latest) return { order_no: null, template_key: 'mac_dinh', replies: ['Anh/chị chưa có đơn nào. Nhắn "1" để đặt đơn mới nhé.', templates.menu] };
    const statusText = latest.status === 'cho' ? `đang ở vị trí số ${waitingPosition(latest)} trong hàng đợi (đang chờ làm)` : latest.status === 'dang_lam' ? 'đang làm' : latest.status === 'da_xong' ? 'đã xong' : 'đang nhập thông tin, chưa chốt';
    return { order_no: latest.order_no, template_key: 'mac_dinh', replies: [`Đơn ${latest.order_no} của anh/chị ${statusText}.`, buildSummary(latest)] };
  }
  if (/^(3|báo giá|bao gia|hỏi giá|hoi gia)$/.test(lower)) {
    return { order_no: null, template_key: 'gia', replies: [templates.gia, 'Anh/chị nhắn "1" để đặt đơn, bot sẽ hỏi kích thước và số lượng để báo giá chính xác nhé.', templates.menu] };
  }
  if (/^(4|giờ làm việc|gio lam viec)$/.test(lower)) {
    return { order_no: null, template_key: 'gio_lam_viec', replies: [templates.gio_lam_viec, templates.menu] };
  }
  if (/^(5|địa chỉ|dia chi|liên hệ|lien he)$/.test(lower)) {
    return { order_no: null, template_key: 'dia_chi', replies: ['Địa chỉ xưởng: 608 Lê Hồng Phong, P. Tân Đông Hiệp, TP. Hồ Chí Minh. Điện thoại: 0903394056. Email: donghaibc@gmail.com.', templates.menu] };
  }
  if (/^(6|hủy|huy|hủy đơn|huy don|bắt đầu lại|bat dau lai)$/.test(lower)) {
    const draftIdx = orders.findIndex((o) => o.user_id === userId && o.status === 'dang_nhap');
    if (draftIdx >= 0) { orders.splice(draftIdx, 1); saveOrders(); }
    return { order_no: null, template_key: 'menu', replies: ['Dạ, em đã hủy đơn đang nhập. Anh/chị chọn lại nhé.', templates.menu] };
  }
  // Không có mục khách cần -> dẫn tới Zalo chủ xưởng 0903394056
  if (/^(7|không có|khong co|không tìm thấy|khong tim thay|không có mục|khong co muc|mục khác|muc khac|cần khác|can khac|gặp chủ|gap chu|gặp người|gap nguoi|tư vấn trực tiếp|tu van truc tiep|liên hệ trực tiếp|lien he truc tiep|chat với chủ|chat voi chu|\/lienhe|lienhe)$/.test(lower)) {
    return { order_no: null, template_key: 'lienhe', replies: ['Dạ, nếu mục anh/chị cần không có trong danh sách, anh/chị nhắn trực tiếp cho chủ xưởng qua Zalo số 0903394056 nhé: https://zalo.me/0903394056 — Anh Hà Đông Hải sẽ tư vấn trực tiếp cho anh/chị ạ. Hoặc nhắn "menu" để quay lại mục lục.'] };
  }
  return null;
}

// ---------- Luồng nhận đơn theo từng bước ----------
function handleOrderMessage(item) {
  const templates = config.REPLY_TEMPLATES || {};
  const text = (item.text || '').trim();
  const userId = item.user_id;
  const lower = text.toLowerCase();

  // Khách bị cấm: không xử lý luồng lên đơn, chỉ báo bị khóa (chủ xưởng vẫn nhận được tin này)
  const customer = customers.find((c) => c.chat_id === String(item.chat_id || item.user_id));
  if (customer && customer.banned) {
    if (customer.ban_until && Date.now() > new Date(customer.ban_until).getTime()) {
      customer.banned = false; customer.ban_until = null; customer.ban_reason = '';
      saveCustomers();
    } else {
      const untilText = customer.ban_until ? ` đến ${new Date(customer.ban_until).toLocaleString('vi-VN', { timeZone: 'Asia/Ho_Chi_Minh' })}` : '';
      return { order_no: null, template_key: 'banned', replies: [`Tài khoản của anh/chị hiện đang bị tạm khóa${untilText}. Anh/chị vui lòng liên hệ chủ xưởng qua Zalo 0903394056 hoặc email donghaibc@gmail.com ạ.`] };
    }
  }

  // Khách đang ở chế độ chat với trợ lý (đã chọn mục 0): tin nhắn là trò chuyện tự do,
  // gửi cho trợ lý trả lời, không đưa vào luồng lên đơn. Nhắn số 0-7 hoặc "menu" để thoát.
  const chatOrder = findDraftOrder(userId) || findLatestOrder(userId);
  if (chatOrder && chatOrder.chat_mode) {
    if (/^(menu|0|1|2|3|4|5|6|7)$/.test(lower)) {
      chatOrder.chat_mode = false;
      chatOrder.updated_at = new Date().toISOString();
      saveOrders();
    } else {
      return { order_no: chatOrder.order_no, template_key: 'chat_tro_ly', replies: ['Dạ, em đã gửi tin của anh/chị cho trợ lý rồi ạ, trợ lý sẽ trả lời anh/chị sớm nhé.'] };
    }
  }

  // Lựa chọn bấm số ở từng bước lên đơn — ưu tiên trước mục lục chung,
  // vì số 1-6 ở đây là lựa chọn cho bước hiện tại, không phải mục lục.
  // Zalo không có nút bấm như Telegram, nên khách nhắn số để chọn.
  const draftForChoice = findDraftOrder(userId);
  if (draftForChoice) {
    const stepForChoice = draftForChoice.step || 'hoi_ten_sdt';
    if (stepForChoice === 'hoi_dich_vu' && /^[1-6]$/.test(lower)) {
      const services = { 1: 'Gia công', 2: 'Hàn', 3: 'Cắt', 4: 'Tiện', 5: 'Phay', 6: 'Chi tiết máy' };
      draftForChoice.service = services[lower];
      draftForChoice.step = 'hoi_kich_thuoc';
      draftForChoice.updated_at = new Date().toISOString();
      saveOrders();
      return { order_no: draftForChoice.order_no, template_key: 'hoi_kich_thuoc', replies: [templates.hoi_kich_thuoc] };
    }
    if (stepForChoice === 'hoi_ngay' && /^[1-3]$/.test(lower)) {
      const today = new Date(Date.now() + 7 * 60 * 60 * 1000);
      const fmt = (d) => `${String(d.getUTCDate()).padStart(2, '0')}/${String(d.getUTCMonth() + 1).padStart(2, '0')}/${d.getUTCFullYear()}`;
      const tomorrow = new Date(today.getTime() + 24 * 60 * 60 * 1000);
      const saturday = new Date(today.getTime());
      while (saturday.getUTCDay() !== 6) saturday.setUTCDate(saturday.getUTCDate() + 1);
      const dates = { 1: `Hôm nay (${fmt(today)})`, 2: `Ngày mai (${fmt(tomorrow)})`, 3: `Cuối tuần này (${fmt(saturday)})` };
      draftForChoice.due_date = dates[lower];
      draftForChoice.step = 'hoi_dia_chi';
      draftForChoice.updated_at = new Date().toISOString();
      saveOrders();
      return { order_no: draftForChoice.order_no, template_key: 'hoi_dia_chi', replies: [templates.hoi_dia_chi] };
    }
    if (stepForChoice === 'xac_nhan' && lower === '1') {
      draftForChoice.status = 'cho';
      draftForChoice.step = 'hoan_thanh';
      draftForChoice.updated_at = new Date().toISOString();
      saveOrders();
      const doneText = fillTemplate(templates.da_nhan_don, draftForChoice);
      return { order_no: draftForChoice.order_no, template_key: 'da_nhan_don', replies: [doneText, buildSummary(draftForChoice), templates.menu] };
    }
    if (stepForChoice === 'xac_nhan' && lower === '2') {
      draftForChoice.step = 'hoi_ten_sdt';
      draftForChoice.updated_at = new Date().toISOString();
      saveOrders();
      return { order_no: draftForChoice.order_no, template_key: 'chao', replies: ['Dạ, anh/chị nhắn lại giúp em tên và số điện thoại để em sửa đơn nhé.'] };
    }
  }

  // Mục lục chọn số — ưu tiên trước luồng lên đơn, để khách nhắn "menu"
  // hoặc số 1-6 bất cứ lúc nào cũng được trả lời đúng lựa chọn.
  const menuResult = handleMenuChoice(item);
  if (menuResult) return menuResult;

  // Khách muốn đặt đơn mới sau khi đã có đơn chờ
  if (/^(đặt thêm|dat them|đơn mới|don moi|đặt đơn mới)/.test(lower)) {
    const order = createOrder(userId);
    return { order_no: order.order_no, template_key: 'hoi_ten_sdt', replies: [templates.hoi_ten_sdt, templates.huong_dan_len_don] };
  }

  let order = findDraftOrder(userId);
  // Chưa có đơn nháp -> tạo đơn mới, chào khách
  if (!order) {
    const latest = findLatestOrder(userId);
    // Nếu đã có đơn chờ và khách chỉ nhắn thêm (không phải đặt mới) -> báo trạng thái đơn
    // Nhưng nếu khách hỏi điều bot không trả lời được -> nhờ chủ xưởng trả lời
    if (latest && latest.status === 'cho' && !/^(chào|chao|hello|hi|alo|xin chào)/.test(lower)) {
      const isQuestion = /[?]/.test(text) || /(cho hỏi|cho hoi|bao giờ|bao gio|khi nào|khi nao|thế nào|the nao|tại sao|tai sao|làm sao|lam sao|được không|duoc khong|có làm|co lam|không ạ|khong a)$/.test(lower);
      if (isQuestion) {
        return { order_no: latest.order_no, template_key: 'khong_hieu', replies: [templates.khong_hieu, templates.menu] };
      }
      const statusMsg = `Đơn ${latest.order_no} của anh/chị đang ở vị trí số ${waitingPosition(latest)} trong hàng đợi (trạng thái: đang chờ). Xưởng sẽ làm theo thứ tự đến trước ạ. Anh/chị muốn đặt thêm thì nhắn "đặt thêm" nhé.`;
      return { order_no: latest.order_no, template_key: 'mac_dinh', replies: [statusMsg] };
    }
    order = createOrder(userId);
    const replies = [templates.chao, templates.huong_dan_len_don, templates.menu];
    if (isOutsideWorkingHours()) replies.push(templates.het_gio);
    return { order_no: order.order_no, template_key: 'chao', replies };
  }

  // Đã có đơn nháp -> xử lý theo bước hiện tại
  const step = order.step || 'hoi_ten_sdt';

  // Khách hỏi giá / giờ giữa chừng: trả lời thông tin rồi hỏi lại bước hiện tại, không mất bước
  // Ngoại lệ: ở bước tên+SĐT mà tin nhắn có kèm số điện thoại (vd "Gia Minh 090...") thì
  // ưu tiên nhận tên+SĐT trước — tránh nhầm tên chứa "gia" thành hỏi giá.
  const hasPhoneNumber = /(0\d{9}|\+84\d{9,10}|84\d{9})/.test(text);
  if (step !== 'hoi_dich_vu' && !(step === 'hoi_ten_sdt' && hasPhoneNumber)) {
    const info = pickInfoTemplate(text);
    if (info) {
      const repeatQ = templates[step] || (step === 'hoi_ten_sdt' ? templates.hoi_ten_sdt : templates.mac_dinh);
      return { order_no: order.order_no, template_key: info.key, replies: [info.text, repeatQ] };
    }
  }

  // Khách hỏi điều bot không trả lời được (vd "có làm inox không?") -> nhờ chủ xưởng trả lời
  const isQuestion = /[?]/.test(text) || /(cho hỏi|cho hoi|có làm|co lam|có nhận|co nhan|làm được|lam duoc|bao giờ|bao gio|khi nào|khi nao|thế nào|the nao|tại sao|tai sao|làm sao|lam sao|được không|duoc khong|không ạ|khong a)$/.test(lower);
  if (step === 'hoi_ten_sdt') {
    const phoneMatch = text.match(/(0\d{9}|\+84\d{9,10}|84\d{9})/);
    // Khách chào lại giữa chừng ("alo", "xin chào") -> hiện lại mở đầu + mục lục, không hỏi lặp
    if (/^(alo|xin chào|xin chao|chào|chao|hello|hi|hey|chào bạn|chao ban)$/.test(lower)) {
      return { order_no: order.order_no, template_key: 'chao', replies: [templates.chao, templates.huong_dan_len_don, templates.menu] };
    }
    if (!phoneMatch && isQuestion) {
      return { order_no: order.order_no, template_key: 'khong_hieu', replies: [templates.khong_hieu, templates.menu] };
    }
    if (!phoneMatch) {
      // Khách nhắn linh tinh nhiều lần mà không cho tên+SĐT -> đừng lặp lại đúng 1 câu,
      // hiện thêm mục lục để khách chọn lại
      order.repeat_count = (order.repeat_count || 0) + 1;
      order.updated_at = new Date().toISOString();
      saveOrders();
      if (order.repeat_count >= 2) {
        return { order_no: order.order_no, template_key: 'hoi_ten_sdt', replies: ['Anh/chị nhắn tên và số điện thoại giúp em nhé, hoặc chọn trong mục lục dưới đây ạ.', templates.menu] };
      }
      return { order_no: order.order_no, template_key: 'chao', replies: ['Anh/chị cho em xin tên và số điện thoại nhé. Ví dụ: Anh Nam 0901234567.'] };
    }
    order.repeat_count = 0;
    const phone = phoneMatch[0];
    const name = text.replace(phone, '').replace(/^(tôi là|toi la|mình là|minh la|em là|em la|anh là|anh la|chị là|chi la|tên|ten|tên em|ten em)\s*/i, '').trim() || '(chưa rõ tên)';
    order.name = name;
    order.phone = phone;
    order.step = 'hoi_dich_vu';
    order.updated_at = new Date().toISOString();
    saveOrders();
    return { order_no: order.order_no, template_key: 'hoi_dich_vu', replies: [`Cảm ơn anh/chị ${name} ạ. ${templates.hoi_dich_vu}`] };
  }

  if (step === 'hoi_dich_vu') {
    order.service = text;
    order.step = 'hoi_kich_thuoc';
    order.updated_at = new Date().toISOString();
    saveOrders();
    return { order_no: order.order_no, template_key: 'hoi_kich_thuoc', replies: [templates.hoi_kich_thuoc] };
  }

  if (step === 'hoi_kich_thuoc') {
    order.size_qty = text;
    order.step = 'hoi_ngay';
    order.updated_at = new Date().toISOString();
    saveOrders();
    return { order_no: order.order_no, template_key: 'hoi_ngay', replies: [templates.hoi_ngay] };
  }

  if (step === 'hoi_ngay') {
    order.due_date = text;
    order.step = 'hoi_dia_chi';
    order.updated_at = new Date().toISOString();
    saveOrders();
    return { order_no: order.order_no, template_key: 'hoi_dia_chi', replies: [templates.hoi_dia_chi] };
  }

  if (step === 'hoi_dia_chi') {
    order.address = text;
    order.step = 'xac_nhan';
    order.updated_at = new Date().toISOString();
    saveOrders();
    const confirmText = fillTemplate(templates.xac_nhan || 'Em tóm tắt lại đơn:\n{summary}', order);
    return { order_no: order.order_no, template_key: 'xac_nhan', replies: [confirmText] };
  }

  if (step === 'xac_nhan') {
    if (/(sai|không đúng|khong dung|sửa|sua|nhập lại|nhap lai)/.test(lower)) {
      order.step = 'hoi_ten_sdt';
      order.updated_at = new Date().toISOString();
      saveOrders();
      return { order_no: order.order_no, template_key: 'chao', replies: ['Dạ, anh/chị nhắn lại giúp em tên và số điện thoại để em sửa đơn nhé.'] };
    }
    if (/(đúng|dung|xác nhận|xac nhan|đồng ý|dong y|^ok$|chốt|chot|ok ạ|đúng rồi)/.test(lower)) {
      order.status = 'cho';
      order.step = 'hoan_thanh';
      order.updated_at = new Date().toISOString();
      saveOrders();
      const doneText = fillTemplate(templates.da_nhan_don, order);
      const summaryText = buildSummary(order);
      return { order_no: order.order_no, template_key: 'da_nhan_don', replies: [doneText, summaryText, templates.menu] };
    }
    // Khách nhắn gì khác ở bước xác nhận -> nhắc lại tóm tắt
    const confirmText = fillTemplate(templates.xac_nhan || 'Em tóm tắt lại đơn:\n{summary}', order);
    return { order_no: order.order_no, template_key: 'xac_nhan', replies: [confirmText] };
  }

  return { order_no: order.order_no, template_key: 'khong_hieu', replies: [templates.khong_hieu, templates.menu] };
}

function createOrder(userId) {
  const now = new Date().toISOString();
  const order = {
    order_no: nextOrderNo(),
    position: orders.length + 1,
    user_id: userId,
    name: '',
    phone: '',
    service: '',
    size_qty: '',
    due_date: '',
    address: '',
    status: 'dang_nhap', // dang_nhap | cho | dang_lam | da_xong
    step: 'hoi_ten_sdt',
    created_at: now,
    updated_at: now,
  };
  orders.push(order);
  saveOrders();
  console.log(`[order] Tạo đơn mới ${order.order_no} cho ${userId} (vị trí ${order.position})`);
  return order;
}

// ---------- Gửi tin qua Zalo OA API ----------
function postJson(url, headers, bodyObj) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const data = JSON.stringify(bodyObj);
    const req = https.request({
      hostname: u.hostname, path: u.pathname + u.search, method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data), ...headers },
    }, (res) => { let raw = ''; res.on('data', (c) => { raw += c; }); res.on('end', () => resolve({ status: res.statusCode, body: raw })); });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}
function postForm(url, headers, formObj) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const data = new URLSearchParams(formObj).toString();
    const req = https.request({
      hostname: u.hostname, path: u.pathname + u.search, method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Content-Length': Buffer.byteLength(data), ...headers },
    }, (res) => { let raw = ''; res.on('data', (c) => { raw += c; }); res.on('end', () => resolve({ status: res.statusCode, body: raw })); });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}
async function refreshAccessTokenIfNeeded() {
  if (!hasRealToken() || isPlaceholder(tokenState.refresh_token)) return false;
  if (tokenState.expires_at && Date.now() < tokenState.expires_at - 5 * 60 * 1000) return false;
  if (!hasRealSecret || !hasRealAppId) { console.warn('[token] Cần APP_ID + APP_SECRET thật để refresh token.'); return false; }
  console.log('[token] Đang refresh access token...');
  try {
    const res = await postForm('https://oauth.zaloapp.com/v4/oa/access_token', { secret_key: APP_SECRET }, { refresh_token: tokenState.refresh_token, app_id: APP_ID });
    const j = JSON.parse(res.body);
    if (j.access_token) {
      tokenState.access_token = j.access_token;
      if (j.refresh_token) tokenState.refresh_token = j.refresh_token;
      tokenState.expires_at = Date.now() + (parseInt(j.expires_in || 3600, 10) * 1000);
      saveToken();
      console.log('[token] Refresh thành công, token mới hết hạn lúc', new Date(tokenState.expires_at).toISOString());
      return true;
    }
    console.warn('[token] Refresh thất bại:', res.body);
    return false;
  } catch (e) { console.error('[token] Lỗi refresh:', e.message); return false; }
}
async function sendZaloMessage(userId, text) {
  const short = String(text || '').slice(0, 2000);
  if (!hasRealToken()) {
    console.log(`[SIMULATE] Gửi cho ${userId}: ${short}`);
    return { simulated: true, user_id: userId, text: short };
  }
  await refreshAccessTokenIfNeeded();
  const res = await postJson('https://openapi.zalo.me/v3.0/oa/message/cs', { access_token: tokenState.access_token }, { recipient: { user_id: userId }, message: { text: short } });
  console.log(`[zalo] Gửi cho ${userId} -> HTTP ${res.status}: ${res.body}`);
  let parsed = {};
  try { parsed = JSON.parse(res.body); } catch (_) {}
  if (parsed.error && parsed.error !== 0) console.warn('[zalo] API trả lỗi:', res.body, '— Lưu ý: chỉ gửi được khi khách tương tác trong 7 ngày gần nhất, miễn phí trong 48h.');
  return { simulated: false, status: res.status, body: res.body };
}

// ---------- Gửi tin qua Zalo Bot Creator API ----------
// POST https://bot-api.zaloplatforms.com/bot<BOT_TOKEN>/sendMessage
// Body: {chat_id, text} — text tối đa 2000 ký tự.
// chat_id là message.chat.id trong webhook (PRIVATE hoặc GROUP).
async function sendBotMessage(chatId, text) {
  const short = String(text || '').slice(0, 2000);
  if (!hasBotToken()) {
    console.log(`[SIMULATE-BOT] Gửi cho chat ${chatId}: ${short}`);
    return { simulated: true, channel: 'bot', chat_id: chatId, text: short };
  }
  const url = `https://bot-api.zaloplatforms.com/bot${BOT_TOKEN}/sendMessage`;
  const res = await postJson(url, {}, { chat_id: String(chatId), text: short });
  console.log(`[bot] Gửi cho chat ${chatId} -> HTTP ${res.status}: ${res.body}`);
  return { simulated: false, channel: 'bot', status: res.status, body: res.body };
}

// Gửi ảnh qua Zalo Bot Creator API: POST /bot<BOT_TOKEN>/sendPhoto
// Body: {chat_id, photo, caption} — photo là URL ảnh công khai.
async function sendBotPhoto(chatId, photoUrl, caption) {
  if (!hasBotToken()) {
    console.log(`[SIMULATE-BOT-PHOTO] Gửi ảnh cho chat ${chatId}: ${photoUrl} — ${caption || ''}`);
    return { simulated: true, channel: 'bot', chat_id: chatId, photo: photoUrl };
  }
  const url = `https://bot-api.zaloplatforms.com/bot${BOT_TOKEN}/sendPhoto`;
  const res = await postJson(url, {}, { chat_id: String(chatId), photo: photoUrl, caption: String(caption || '').slice(0, 2000) });
  console.log(`[bot-photo] Gửi ảnh cho chat ${chatId} -> HTTP ${res.status}: ${res.body}`);
  return { simulated: false, channel: 'bot', status: res.status, body: res.body };
}

// Gửi trả lời theo kênh của tin nhắn gốc: 'bot' dùng Bot API, còn lại dùng OA.
async function sendReply(item, text) {
  if (item.channel === 'bot') return sendBotMessage(item.chat_id || item.user_id, text);
  return sendZaloMessage(item.user_id, text);
}

// ---------- Chuyển tiếp tin nhắn khách về cho chủ xưởng ----------
// Bot API chỉ gửi được tới chat_id (không gửi được tới số điện thoại).
// Chủ xưởng nhắn "/dangky" cho bot để lấy chat_id của mình, rồi điền
// chat_id đó vào biến môi trường OWNER_CHAT_ID trên Render. Sau đó bot
// sẽ gửi bản sao mọi tin nhắn của khách (và đơn đã chốt) về chat đó.
// Số điện thoại chủ xưởng 0903394056 chỉ dùng để hiển thị cho khách,
// không dùng để gửi tin qua Bot API.
function getOwnerChatId() { return OWNER_CHAT_ID || ''; }
async function notifyOwner(item, result) {
  const ownerId = getOwnerChatId();
  if (!ownerId || item.channel !== 'bot') return;
  if (String(item.chat_id || item.user_id) === String(ownerId)) return;
  const who = item.display_name ? `${item.display_name} (${item.chat_id || item.user_id})` : String(item.chat_id || item.user_id);
  let text = result && result.template_key === 'khong_hieu'
    ? `[Bot không hiểu — cần chủ trả lời] ${who}: ${item.text || ''}`
    : result && result.template_key === 'chat_tro_ly'
    ? `[Chat với trợ lý] ${who}: ${item.text || ''}`
    : result && result.template_key === 'banned'
    ? `[Khách bị cấm nhắn tin] ${who}: ${item.text || ''}`
    : `[Tin khách] ${who}: ${item.text || ''}`;
  if (result && result.order_no) text += `\nĐơn: ${result.order_no}`;
  if (result && result.template_key === 'da_nhan_don') {
    const order = orders.find((o) => o.order_no === result.order_no);
    if (order) text += `\nĐơn đã chốt:\n${buildSummary(order)}`;
  }
  try { await sendBotMessage(ownerId, text); } catch (e) { console.warn('[owner] Không gửi được tin cho chủ xưởng:', e.message); }
}

// ---------- Xử lý hàng đợi tuần tự ----------
let isProcessing = false;
async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;
  try {
    while (true) {
      const item = queue.find((q) => q.status === 'cho');
      if (!item) break;
      item.status = 'dang_xu_ly';
      saveQueue();
      console.log(`[queue] Đang xử lý vị trí #${item.position} — ${item.user_id}: ${item.text}`);

      upsertCustomer(item);
      const result = handleOrderMessage(item);
      const sent = [];
      if (result.photoUrl && item.channel === 'bot') {
        sent.push(await sendBotPhoto(item.chat_id || item.user_id, result.photoUrl, result.photoCaption || ''));
      }
      // Lệnh của chủ xưởng (/gui, /gui_anh): gửi tin/ảnh cho khách của đơn đó
      if (result.sendTo && item.channel === 'bot') {
        if (result.sendTo.photoUrl) sent.push(await sendBotPhoto(result.sendTo.chatId, result.sendTo.photoUrl, result.sendTo.photoCaption || ''));
        if (result.sendTo.text) sent.push(await sendBotMessage(result.sendTo.chatId, result.sendTo.text));
      }
      for (const msg of result.replies) {
        sent.push(await sendReply(item, msg));
      }
      // Gửi bản sao tin khách về cho chủ xưởng (nếu đã đăng ký OWNER_CHAT_ID)
      await notifyOwner(item, result);

      item.status = 'da_tra_loi';
      item.template_key = result.template_key;
      item.order_no = result.order_no;
      item.reply_text = result.replies.join('\n---\n');
      item.sent = sent;
      item.processed_at = new Date().toISOString();
      saveQueue();
      console.log(`[queue] Đã trả lời #${item.position} (${item.user_id}) — đơn ${result.order_no} — mẫu "${result.template_key}".`);
      await new Promise((resolve) => setTimeout(resolve, QUEUE_DELAY_MS));
    }
  } catch (e) {
    console.error('[queue] Lỗi xử lý hàng đợi:', e);
  } finally {
    isProcessing = false;
  }
}

// ---------- Báo cáo (tập trung vào đơn) ----------
function buildReport() {
  const waitingOrders = orders.filter((o) => o.status === 'cho');
  const doingOrders = orders.filter((o) => o.status === 'dang_lam');
  const doneOrders = orders.filter((o) => o.status === 'da_xong');
  const draftOrders = orders.filter((o) => o.status === 'dang_nhap');
  const waitingMsgs = queue.filter((q) => q.status === 'cho').length;
  const lines = [];
  lines.push(`BÁO CÁO ĐƠN HÀNG — ${SHOP_NAME}`);
  lines.push(`Thời gian: ${new Date().toLocaleString('vi-VN', { timeZone: 'Asia/Ho_Chi_Minh' })}`);
  lines.push(`Tổng đơn: ${orders.length} | Đang chờ làm: ${waitingOrders.length} | Đang làm: ${doingOrders.length} | Đã xong: ${doneOrders.length} | Đang nhập thông tin: ${draftOrders.length} | Tin nhắn đang chờ xử lý: ${waitingMsgs}`);
  lines.push('--- ĐƠN ĐANG CHỜ (theo thứ tự hàng đợi FIFO) ---');
  if (waitingOrders.length === 0) {
    lines.push('Không có đơn đang chờ.');
  } else {
    waitingOrders.sort((a, b) => a.position - b.position).forEach((o, i) => {
      lines.push(`${i + 1}. ${o.order_no} — ${o.name || '(chưa có tên)'} ${o.phone || ''} — ${o.service || ''} — ${o.size_qty || ''} — cần lấy: ${o.due_date || ''} — ${o.address || ''} — đến lúc ${o.created_at}`);
    });
  }
  if (draftOrders.length) {
    lines.push('--- ĐANG NHẬP THÔNG TIN (chưa chốt đơn) ---');
    draftOrders.forEach((o) => lines.push(`${o.order_no} — ${o.user_id} — bước: ${o.step} — ${o.service || o.name || '(mới chào)'}`));
  }
  return {
    generated_at: new Date().toISOString(),
    shop: SHOP_NAME,
    total_orders: orders.length,
    waiting: waitingOrders.length,
    doing: doingOrders.length,
    done: doneOrders.length,
    drafting: draftOrders.length,
    queue_waiting_messages: waitingMsgs,
    orders: orders.map((o) => ({
      order_no: o.order_no, position: o.position, user_id: o.user_id,
      name: o.name, phone: o.phone, service: o.service, size_qty: o.size_qty,
      due_date: o.due_date, address: o.address, status: o.status, step: o.step, created_at: o.created_at,
    })),
    queue: queue.map((q) => ({ position: q.position, user_id: q.user_id, text: q.text, received_at: q.received_at, status: q.status, order_no: q.order_no || null })),
    text: lines.join('\n'),
  };
}

// ---------- HTTP server ----------
const server = http.createServer(async (req, res) => {
  const parsedUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = parsedUrl.pathname;

  if (req.method === 'GET' && pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      status: 'ok', shop: SHOP_NAME,
      uptime_seconds: Math.floor(process.uptime()),
      queue_length: queue.length,
      waiting_messages: queue.filter((q) => q.status === 'cho').length,
      total_orders: orders.length,
      waiting_orders: orders.filter((o) => o.status === 'cho').length,
      has_token: hasRealToken(),
      mode: hasRealToken() ? 'live' : 'simulate-no-token',
      has_bot_token: hasBotToken(),
      bot_mode: hasBotToken() ? 'live' : 'simulate-no-bot-token',
      has_admin_key: !!ADMIN_KEY,
      has_owner: !!getOwnerChatId(),
      oa_id: OA_ID || null,
    }));
    return;
  }

  if (req.method === 'GET' && pathname === '/queue') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      total: queue.length,
      queue: queue.map((q) => ({ position: q.position, channel: q.channel || 'oa', user_id: q.user_id, chat_id: q.chat_id || null, text: q.text, msg_id: q.msg_id, received_at: q.received_at, status: q.status, template_key: q.template_key || null, order_no: q.order_no || null })),
    }, null, 2));
    return;
  }

  // GET /orders — danh sách đơn theo thứ tự hàng đợi, lọc ?status=cho|dang_lam|da_xong|dang_nhap
  if (req.method === 'GET' && pathname === '/orders') {
    const statusFilter = parsedUrl.searchParams.get('status');
    let list = [...orders].sort((a, b) => a.position - b.position);
    if (statusFilter) list = list.filter((o) => o.status === statusFilter);
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ total: list.length, orders: list }, null, 2));
    return;
  }

  // Danh bạ khách hàng đã nhắn cho bot (id đã lưu): GET /customers
  if (req.method === 'GET' && pathname === '/customers') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ total: customers.length, customers }, null, 2));
    return;
  }

  if (req.method === 'GET' && pathname === '/report') {
    const report = buildReport();
    if (parsedUrl.searchParams.get('format') === 'text' || (req.headers.accept || '').includes('text/plain')) {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end(report.text);
    } else {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(report, null, 2));
    }
    return;
  }

  // POST /orders/:order_no/status — xưởng đổi trạng thái đơn: {status: "dang_lam"|"da_xong"|"cho"}
  if (req.method === 'POST' && pathname.startsWith('/orders/') && pathname.endsWith('/status')) {
    const orderNo = decodeURIComponent(pathname.split('/')[2] || '').toUpperCase();
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      let body = {};
      try { body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'); } catch (_) {}
      const order = orders.find((o) => o.order_no === orderNo);
      if (!order) { res.writeHead(404, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'order not found', order_no: orderNo })); return; }
      const allowed = ['cho', 'dang_lam', 'da_xong'];
      if (!allowed.includes(body.status)) { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'status phải là cho | dang_lam | da_xong' })); return; }
      order.status = body.status;
      order.updated_at = new Date().toISOString();
      saveOrders();
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: true, order }));
    });
    return;
  }

  if (req.method === 'GET' && pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(`<h1>${SHOP_NAME} — Zalo OA Bot nhận đơn</h1>
<p>Server đang chạy. Mode: ${hasRealToken() ? 'live' : 'simulate (chưa có token thật)'} | Đơn: ${orders.length} (chờ: ${orders.filter((o) => o.status === 'cho').length}) | Tin nhắn chờ: ${queue.filter((q) => q.status === 'cho').length}</p>
<ul><li>POST /webhook/zalo — webhook Zalo OA</li><li>POST /webhook/bot — webhook Zalo Bot Creator (event message.text.received)</li><li>GET /orders — danh sách đơn theo thứ tự hàng đợi</li><li>GET /queue — xem hàng đợi tin nhắn</li><li>GET /report — báo cáo đơn chờ (thêm ?format=text để lấy bản text)</li><li>GET /health — kiểm tra server</li><li>POST /orders/DH-001/status — đổi trạng thái đơn</li></ul>`);
    return;
  }

  if (req.method === 'POST' && pathname === '/webhook/zalo') {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const rawBody = Buffer.concat(chunks).toString('utf8');
      let payload = {};
      try { payload = JSON.parse(rawBody || '{}'); } catch (e) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid JSON' }));
        return;
      }
      const check = verifySignature(rawBody, req.url, req.headers);
      if (!check.ok) {
        console.warn('[webhook] Từ chối webhook do chữ ký sai:', check.reason);
        res.writeHead(401, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid signature' }));
        return;
      }
      // TRẢ 200 NGAY — Zalo yêu cầu trong 2 giây, xử lý tiếp sau đó.
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
      if (payload.event_name && payload.event_name !== 'user_send_text') {
        console.log('[webhook] Bỏ qua event:', payload.event_name);
        return;
      }
      const senderId = payload.sender && payload.sender.id ? String(payload.sender.id) : '';
      const msgId = payload.message && payload.message.msg_id ? String(payload.message.msg_id) : '';
      const text = payload.message && payload.message.text ? String(payload.message.text) : '';
      if (!senderId) { console.warn('[webhook] Không có sender.id, bỏ qua.'); return; }
      if (msgId && seenMsgIds.has(msgId)) { console.log('[webhook] Trùng msg_id, bỏ qua:', msgId); return; }
      if (msgId) seenMsgIds.add(msgId);
      const item = { position: nextPosition(), channel: 'oa', user_id: senderId, msg_id: msgId, text, received_at: new Date().toISOString(), status: 'cho', template_key: null, order_no: null };
      queue.push(item);
      saveQueue();
      console.log(`[webhook] Đã đưa vào hàng đợi #${item.position} — ${senderId}: ${text}`);
      setImmediate(() => { processQueue().catch((e) => console.error(e)); });
    });
    req.on('error', () => { try { res.writeHead(500); res.end(); } catch (_) {} });
    return;
  }

  // ---------- Trợ lý Muse thao tác bot từ xa ----------
  // POST /admin/send — body JSON: {key, order_no, chat_id, text, photo, caption}
  // key phải khớp ADMIN_KEY trên Render (chưa đặt ADMIN_KEY thì luôn 403).
  // order_no (vd DH-001) để gửi cho khách của đơn đó; chat_id để gửi thẳng cho 1 chat.
  // text: tin nhắn cần gửi. photo: "logo" hoặc URL ảnh công khai.
  if (req.method === 'POST' && pathname === '/admin/send') {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', async () => {
      let body = {};
      try { body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'); } catch (_) { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'invalid JSON' })); return; }
      if (!ADMIN_KEY || String(body.key || req.headers['x-admin-key'] || '') !== ADMIN_KEY) {
        console.warn('[admin] Từ chối /admin/send do key sai hoặc chưa đặt ADMIN_KEY.');
        res.writeHead(403, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'forbidden' }));
        return;
      }
      let chatId = String(body.chat_id || '');
      let orderNo = '';
      if (body.order_no) {
        const target = orders.find((o) => o.order_no.toUpperCase() === String(body.order_no).toUpperCase());
        if (!target) { res.writeHead(404, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'order not found' })); return; }
        chatId = target.user_id;
        orderNo = target.order_no;
      }
      if (!chatId) { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'missing chat_id or order_no' })); return; }
      const sent = [];
      if (body.photo) {
        const photoUrl = body.photo === 'logo' ? LOGO_URL : String(body.photo);
        sent.push(await sendBotPhoto(chatId, photoUrl, body.caption || ''));
      }
      if (body.text) sent.push(await sendBotMessage(chatId, String(body.text)));
      console.log(`[admin] Muse đã gửi cho chat ${chatId}${orderNo ? ` (đơn ${orderNo})` : ''}: ${body.text || ''} ${body.photo || ''}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, chat_id: chatId, order_no: orderNo || null, sent }));
    });
    req.on('error', () => { try { res.writeHead(500); res.end(); } catch (_) {} });
    return;
  }

  // ---------- Webhook Zalo Bot Creator ----------
  // POST /webhook/bot — event message.text.received, header
  // X-Bot-Api-Secret-Token phải khớp BOT_WEBHOOK_SECRET.
  // Trả 200 ngay rồi mới xử lý, dùng chung hàng đợi FIFO và luồng
  // nhận đơn với OA. user_id dùng chat.id để đơn theo từng cuộc trò
  // chuyện (PRIVATE hoặc GROUP).
  if (req.method === 'POST' && pathname === '/webhook/bot') {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const rawBody = Buffer.concat(chunks).toString('utf8');
      let payload = {};
      try { payload = JSON.parse(rawBody || '{}'); } catch (e) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid JSON' }));
        return;
      }
      if (hasBotWebhookSecret()) {
        const got = String(req.headers['x-bot-api-secret-token'] || '');
        if (got !== BOT_WEBHOOK_SECRET) {
          console.warn('[webhook-bot] Từ chối webhook do Secret Token sai.');
          res.writeHead(403, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ message: 'Unauthorized' }));
          return;
        }
      } else {
        console.warn('[webhook-bot] Chưa có BOT_WEBHOOK_SECRET — chạy ở chế độ DEV, bỏ qua kiểm tra Secret Token. Điền secret thật trước khi đưa lên production.');
      }
      // TRẢ 200 NGAY, xử lý tiếp sau đó.
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ message: 'Success' }));
      if (payload.event_name && payload.event_name !== 'message.text.received') {
        console.log('[webhook-bot] Bỏ qua event:', payload.event_name);
        return;
      }
      const msg = payload.message || {};
      const chatId = msg.chat && msg.chat.id ? String(msg.chat.id) : '';
      const fromId = msg.from && msg.from.id ? String(msg.from.id) : '';
      const displayName = msg.from && msg.from.display_name ? String(msg.from.display_name) : '';
      const msgId = msg.message_id ? String(msg.message_id) : '';
      const text = msg.text ? String(msg.text) : '';
      if (!chatId || !text) { console.warn('[webhook-bot] Thiếu chat.id hoặc text, bỏ qua.'); return; }
      if (msgId && seenMsgIds.has(msgId)) { console.log('[webhook-bot] Trùng message_id, bỏ qua:', msgId); return; }
      if (msgId) seenMsgIds.add(msgId);
      const item = { position: nextPosition(), channel: 'bot', user_id: chatId, chat_id: chatId, from_id: fromId, display_name: displayName, msg_id: msgId, text, received_at: new Date().toISOString(), status: 'cho', template_key: null, order_no: null };
      queue.push(item);
      saveQueue();
      console.log(`[webhook-bot] Đã đưa vào hàng đợi #${item.position} — chat ${chatId} (${displayName || fromId}): ${text}`);
      setImmediate(() => { processQueue().catch((e) => console.error(e)); });
    });
    req.on('error', () => { try { res.writeHead(500); res.end(); } catch (_) {} });
    return;
  }

  if (req.method === 'GET' && pathname === '/oauth/callback') {
    const code = parsedUrl.searchParams.get('code') || '';
    const oaId = parsedUrl.searchParams.get('oa_id') || OA_ID || '';
    const error = parsedUrl.searchParams.get('error') || '';
    if (error) {
      res.writeHead(400, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<h1>Zalo OA cấp quyền thất bại</h1><p>Lỗi: ${error}</p>`);
      return;
    }
    if (!code) {
      res.writeHead(400, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end('<h1>Thiếu mã ủy quyền (code)</h1><p>Zalo chưa trả về code. Hãy mở lại đường dẫn cấp quyền OA.</p>');
      return;
    }
    if (!hasRealSecret || !hasRealAppId) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<h1>Đã nhận mã ủy quyền</h1><p>OA: ${oaId}</p><p>Code: ${code}</p><p>Server chưa có APP_ID / APP_SECRET nên chưa đổi code lấy token được. Hãy điền APP_ID và APP_SECRET vào biến môi trường rồi mở lại đường dẫn này với cùng code (code chỉ dùng được 1 lần, nếu hết hạn thì xin lại).</p>`);
      return;
    }
    try {
      const form = { app_id: APP_ID, code };
      const challenge = parsedUrl.searchParams.get('code_challenge') || config.CODE_CHALLENGE || '';
      if (challenge) form.code_challenge = challenge;
      const tokenRes = await postForm('https://oauth.zaloapp.com/v4/oa/access_token', { secret_key: APP_SECRET }, form);
      let j = {};
      try { j = JSON.parse(tokenRes.body); } catch (_) {}
      if (j.access_token) {
        tokenState.access_token = j.access_token;
        if (j.refresh_token) tokenState.refresh_token = j.refresh_token;
        tokenState.expires_at = Date.now() + (parseInt(j.expires_in || 3600, 10) * 1000);
        saveToken();
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(`<h1>Cơ Khí Đông Hải — Đã nối OA thành công</h1><p>OA: ${oaId}</p><p>Access token đã lưu, hết hạn lúc ${new Date(tokenState.expires_at).toISOString()}. Bot đã sẵn sàng nhận tin nhắn.</p>`);
      } else {
        res.writeHead(400, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(`<h1>Đổi code lấy token thất bại</h1><p>Zalo trả về: ${tokenRes.body}</p>`);
      }
    } catch (e) {
      res.writeHead(500, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<h1>Lỗi đổi token</h1><p>${e.message}</p>`);
    }
    return;
  }

  // Ảnh logo của xưởng: tải file logo-co-khi-dong-hai.png lên repo GitHub
  // thì bot sẽ gửi được ảnh này qua sendPhoto tại LOGO_URL.
  if (req.method === 'GET' && pathname === '/logo.png') {
    const filePath = path.join(DIR, 'logo-co-khi-dong-hai.png');
    if (fs.existsSync(filePath)) {
      res.writeHead(200, { 'Content-Type': 'image/png' });
      res.end(fs.readFileSync(filePath));
    } else {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Chưa có ảnh logo. Hãy tải file logo-co-khi-dong-hai.png lên repo GitHub.');
    }
    return;
  }

  // File xác thực domain của Zalo: đặt file zalo_verifierXXX.html vào thư mục bot, Zalo sẽ đọc tại /zalo_verifierXXX.html
  if (req.method === 'GET' && /^\/zalo_verifier[^/]*\.html$/.test(pathname)) {
    const filePath = path.join(DIR, pathname.slice(1));
    if (fs.existsSync(filePath)) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(fs.readFileSync(filePath, 'utf8'));
    } else {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Chưa có file xác thực domain này. Hãy tải file zalo_verifier từ developers.zalo.me và đặt vào thư mục bot.');
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'not found' }));
});

server.listen(PORT, () => {
  console.log(`${SHOP_NAME} — Zalo OA Bot đang chạy tại http://localhost:${PORT}`);
  console.log(`Mode: ${hasRealToken() ? 'live (có token)' : 'simulate (chưa có token thật — chỉ log, không gọi API Zalo)'}`);
  console.log(`Bot Creator: ${hasBotToken() ? 'live (có BOT_TOKEN)' : 'simulate (chưa có BOT_TOKEN — chỉ log, không gọi Bot API)'} | Webhook: POST /webhook/bot`);
  if (!hasRealSecret) console.log('Cảnh báo: chưa có APP_SECRET — webhook chạy ở chế độ DEV.');
  if (!hasBotWebhookSecret()) console.log('Cảnh báo: chưa có BOT_WEBHOOK_SECRET — webhook Bot Creator chạy ở chế độ DEV.');
  console.log(`Đơn hiện tại: ${orders.length} đơn. Hàng đợi tin nhắn: ${queue.length} tin. QUEUE_DELAY_MS=${QUEUE_DELAY_MS}`);
  if (queue.some((q) => q.status === 'cho' || q.status === 'dang_xu_ly')) {
    for (const q of queue) if (q.status === 'dang_xu_ly') q.status = 'cho';
    saveQueue();
    setImmediate(() => { processQueue().catch((e) => console.error(e)); });
  }
});
