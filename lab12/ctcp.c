/******************************************************************************
 * ctcp.c
 * ------
 * cTCP Lab 2: sliding window.
 *
 *****************************************************************************/

#include "ctcp.h"
#include "ctcp_linked_list.h"
#include "ctcp_sys.h"
#include "ctcp_utils.h"

#define SEGMENT_HDR_SIZE sizeof(ctcp_segment_t)
#define MAX_RETRANSMIT 5

/* Cấu trúc lưu các segment đã gửi trong ll*/
typedef struct send_segment {
  ctcp_segment_t *segment;  // Segment ở network order
  size_t len;               // Header + Payload

  uint32_t start_seq;       // sequence number đầu tiên
  uint32_t end_seq;         // sequence number tiếp

  long sent_time;           // Thời gian bắt đầu gửi
  int rext_count;           // Số lần thực hiện gửi lại
} send_segment_t;

/* Cấu trúc lưu các segment đã nhận trong ll*/
typedef struct recv_segment {
  ctcp_segment_t *segment;  // Segment ở host order
  size_t len;                // Header +

  uint32_t start_seq;
  uint32_t end_seq;
} recv_segment_t;

struct ctcp_state
{
  struct ctcp_state *next;  /* Next in linked list */
  struct ctcp_state **prev; /* Prev in linked list */

  conn_t *conn;      /* Connection object */
  ctcp_config_t *cfg;

  uint32_t seqno;    /* Seqno của byte kế tiếp sẽ gửi */
  uint32_t ackno;    /* Seqno của byte kế tiếp mong đợi nhận */

  uint32_t send_base;

  /* Flow control */
  uint16_t peer_window;

  /* Sliding Window queues */
  linked_list_t *send_queue;
  linked_list_t *recv_queue;

  /* Quản lý FIN */
  bool fin_sent;
  bool fin_received;
  bool fin_pending;
  uint32_t pending_fin_seq;
  bool fin_acked;
};

static ctcp_state_t *state_list;

static void perr(const char *str)
{
  fprintf(stderr, "Error: %s\n", str);
}

static void _segment_hton(ctcp_segment_t *segment)
{
  segment->seqno = htonl(segment->seqno);
  segment->ackno = htonl(segment->ackno);
  segment->len = htons(segment->len);
  segment->flags = htonl(segment->flags);
  segment->window = htons(segment->window);
}

static void _segment_ntoh(ctcp_segment_t *segment)
{
  segment->seqno = ntohl(segment->seqno);
  segment->ackno = ntohl(segment->ackno);
  segment->len = ntohs(segment->len);
  segment->flags = ntohl(segment->flags);
  segment->window = ntohs(segment->window);
}

static bool _can_close(ctcp_state_t *s){
  return (s->fin_received && s->fin_sent && s->fin_acked &&
        ll_length(s->recv_queue) == 0 && ll_length(s->send_queue) == 0);
}

static uint16_t _recv_window_available(ctcp_state_t *state){
  // Lấy kích thước cửa sổ nhận
  return state->cfg->recv_window;
}
/* Kiểm tra độ dài và checksum. Segment đang ở network order. 
*  segment là gói tin và len là kích thước của gói tin đó
*/
static int _is_segment_valid(ctcp_segment_t *segment, size_t len)
{
  if (len < SEGMENT_HDR_SIZE || segment == NULL)
    return -1;

  size_t seg_len = ntohs(segment->len);
  if (seg_len < SEGMENT_HDR_SIZE || seg_len > len
    || seg_len > SEGMENT_HDR_SIZE + MAX_SEG_DATA_SIZE)
    return -1;

  uint16_t recv_sum = segment->cksum;
  segment->cksum = 0;
  uint16_t calc_sum = cksum(segment, (uint16_t)seg_len);
  segment->cksum = recv_sum;
  if (calc_sum != recv_sum)
  {
    perr("checksum mismatch");
    return -1;
  }
  return 0;
}

// Tạo segment, chưa gửi
static ctcp_segment_t *_segment_create(ctcp_state_t *state, uint32_t flags, const void *data, size_t len)
{
  if (len > MAX_SEG_DATA_SIZE ||
    (len > 0 && data == NULL))
{
  return NULL;
}
  size_t seg_len = SEGMENT_HDR_SIZE + len;
  ctcp_segment_t *seg = calloc(1, seg_len);
  if (seg == NULL){
    perr("Cant create segment");
    return NULL;
  }

  seg->seqno = state->seqno;
  seg->ackno = state->ackno;
  seg->len = (uint16_t)seg_len;
  seg->flags = flags;
  seg->window = _recv_window_available(state);
  if (len > 0 && data != NULL)
    memcpy(seg->data, data, len);

  _segment_hton(seg);
  seg->cksum = 0;
  seg->cksum = cksum(seg, (uint16_t)seg_len);

  return seg;
}

/**
 * Gửi segment. Segment mang data hoặc FIN được lưu lại để chờ ACK
 * (và retransmit); ACK thuần thì gửi rồi bỏ.
 * flags ở host order.
 */
static int _segment_send(ctcp_state_t *state, uint32_t flags, const void *data, size_t len)
{
  ctcp_segment_t *seg = _segment_create(state, flags, data, len);
  if (seg == NULL)
    return -1;
  size_t seg_len = SEGMENT_HDR_SIZE + len;

  // Quản lý gói tin và đưa vào
  if (len > 0 || (flags & FIN)){
    send_segment_t *entry = calloc(1, sizeof(send_segment_t));
    if (entry == NULL){
      free(seg);
      return -1;
    }
    // Tính số bytes của data (len) và FIN (1 byte) nếu có
    uint32_t consumed = (uint32_t)len + ((flags & FIN) ? 1 : 0);
    /*Thay đổi: tạo entry và lưu vào send_queue rồi mới gửi gói tin.
    * Lí do: Nếu gửi gói tin trước mà cấp phát queue thất bại thì không quản lý được gói tin
    */
    entry->segment = seg;
    entry->len = seg_len;
    entry->start_seq = state->seqno;
    entry->end_seq = state->seqno + consumed;
    fprintf(stderr, "End_seq: %u\n", entry->end_seq);
    entry->rext_count = 0;
    entry->sent_time = current_time();
    ll_node_t *node = ll_add(state->send_queue, entry);
    if (node == NULL) {
      free(entry->segment);
      free(entry);
      return -1;
    }

    if (conn_send(state->conn, seg, seg_len) == -1){
      perr("segment send fail");
      ll_remove(state->send_queue, node);
      free(entry->segment);
      free(entry);
      return -1;
    }
    // Update seqno của state bằng số byte đã gửi
    state->seqno += consumed;
  } else {
    // Đây là gói tin ACK chỉ cần gửi ACK không cần lưu lại
    if (conn_send(state->conn, seg, seg_len) == -1){
      perr("segment send fail");
      free(seg);
      return -1;
    }
    free(seg);
  }

  return 0;
}

/* Helper gửi ack*/
static void _send_ack(ctcp_state_t *state)
{
  if (_segment_send(state, ACK, NULL, 0) < 0)
    perr("cannot send ACK");
}


/* Helper xử lý ack thu được */
static void _process_ack(ctcp_state_t *state, uint32_t ackno)
{
  if ((uint32_t)(ackno - state->send_base) > (uint32_t)(state->seqno - state->send_base))
    return;

  fprintf(stderr,
        "[ACK] ack=%u base=%u seq=%u queue=%d\n",
        ackno,
        state->send_base,
        state->seqno,
        (int)ll_length(state->send_queue));
  // Duyệt danh sách các gói tin đã gửi chưa được ACK
  ll_node_t *node = ll_front(state->send_queue);
  while (node != NULL) {
    ll_node_t *next = node->next;
    
    // Lấy thông tin từ segment hiện 
    send_segment_t *entry = (send_segment_t *)node->object;
    // Nếu ackno = entry->end_seq thì ack của gói tin 
    if ((uint32_t)(entry->end_seq - state->send_base) <=
        (uint32_t)(ackno - state->send_base)) {
      if (ntohl(entry->segment->flags) & FIN)
        state->fin_acked = true;
      // Xóa gói tin ra khỏi 
      ll_remove(state->send_queue, node);
      free(entry->segment);
      free(entry);
    } else if (ackno != entry->start_seq &&
           (uint32_t)(ackno - entry->start_seq) <
           (uint32_t)(entry->end_seq - entry->start_seq)) {
      /*Segment được ACK một phần dữ liệu chứ không nhận được hết*/
      // Tính toán số byte đã nhận
      size_t acknowledged = ackno - entry->start_seq;
      size_t payload = entry->len - SEGMENT_HDR_SIZE;
      // Chuyển phần dữ liệu chưa nhận về phía trước bộ nhớ
      fprintf(stderr, "Du lieu chua nhan dc het o day ACK: %u, end_seq: %u\n",ackno, entry->end_seq);
      memmove(entry->segment->data, entry->segment->data + acknowledged,
              payload - acknowledged);
      entry->len -= acknowledged;
      entry->start_seq = ackno;
      entry->segment->seqno = htonl(ackno);
      entry->segment->len = htons(entry->len);
      entry->segment->cksum = 0;
      entry->segment->cksum = cksum(entry->segment, entry->len);
    }
    // chuyển sang segment tiếp theo
    node = next;
  }
  // Cập nhật lại giá trị đầu của seq chưa nhận
  state->send_base = ackno;
}

// Tính kích thước cửa sổ gửi
static size_t _send_window_available(ctcp_state_t *state){
  uint32_t in_flight = state->seqno - state->send_base;
  size_t window = state->peer_window;
  if (in_flight >= window) return 0;
  return window - in_flight;
}

/* So sánh thứ tự sequence number, hỗ trợ wrap-around. */
static int _seq_before(uint32_t a, uint32_t b)
{
  return (int32_t)(a - b) < 0;
}

/* Sao chép khoảng [start, end) vào queue ngay trước next, hoặc nối cuối nếu next là NULL. */
static bool _buffer_gap(linked_list_t *queue, ll_node_t *next,
                        const ctcp_segment_t *segment, uint32_t start, uint32_t end)
{
  size_t length = end - start;
  recv_segment_t *entry = calloc(1, sizeof(*entry));
  if (!entry)
    return false;

  entry->len = SEGMENT_HDR_SIZE + length;
  entry->segment = calloc(1, entry->len);
  if (!entry->segment) {
    free(entry);
    return false;
  }

  entry->start_seq = start;
  entry->end_seq = end;
  uint32_t offset = start - segment->seqno;
  memcpy(entry->segment->data, segment->data + offset, length);

  ll_node_t *added;
  if (!next)
    added = ll_add(queue, entry);
  else if (!next->prev)
    added = ll_add_front(queue, entry);
  else
    added = ll_add_after(queue, next->prev, entry);

  if (!added) {
    free(entry->segment);
    free(entry);
    return false;
  }
  return true;
}

/* Giới hạn payload trong cửa sổ nhận, rồi lưu các khoảng còn thiếu theo thứ tự. */
static void _handle_data(ctcp_state_t *state, ctcp_segment_t *segment, size_t data_len)
{
  if (state->fin_received)
    return;

  // Khi dữ liệu đến nhưng không đủ sẽ bị xử lý 1 phần trước, 
  // phần còn lại sẽ xử lý ở gói tin gửi lần 2
  uint32_t start = segment->seqno;
  if (_seq_before(start, state->ackno)) {
    uint32_t acknowledged = state->ackno - start;
    if (acknowledged >= data_len)
      return;
    start = state->ackno;
    data_len -= acknowledged;
  }

  // Kiểm tra xem gói tin có bị ngoài kích thước cửa sổ nhận không
  uint32_t distance = start - state->ackno;
  if (distance >= state->cfg->recv_window || data_len == 0)
    return;
  
  // Tính kích thước cửa sổ còn trống
  size_t available = state->cfg->recv_window - distance;
  uint32_t end = start + (data_len < available ? data_len : available);

  linked_list_t *queue = state->recv_queue;
  ll_node_t *node = ll_front(queue);
  for (; node; node = node->next) {
    recv_segment_t *stored = node->object;
    if (!_seq_before(start, stored->end_seq))
      continue;  // Entry nằm trước gói tin
    if (!_seq_before(stored->start_seq, end))
      break;     // Các entry còn lại đều nằm sau gói tin

    // Có giao nhau: lưu khoảng trống trước entry, rồi bỏ qua các byte đã có.
    if (_seq_before(start, stored->start_seq)) {
      if (!_buffer_gap(queue, node, segment, start, stored->start_seq))
        return;
    }
    if (!_seq_before(stored->end_seq, end))
      return;    // Entry này đã phủ tới cuối payload.
    start = stored->end_seq;
  }

  // Phần đuôi [start, end) còn thiếu nằm trước node, hoặc ở cuối queue.
  _buffer_gap(queue, node, segment, start, end);
}

/* Ghi nhớ vị trí FIN để báo EOF khi mọi byte trước FIN đã được giao theo thứ tự. */
static void _handle_fin(ctcp_state_t *state, ctcp_segment_t *segment)
{
  // FIN đứng ngay sau byte payload cuối cùng; FIN thuần có fin_seq bằng seqno.
  uint32_t fin_seq = segment->seqno + segment->len - SEGMENT_HDR_SIZE;
  // Chỉ ghi nhận FIN khi chưa xử lý EOF, fin_seq từ ackno trở đi và còn nằm trước mép phải.
  if (!state->fin_received && !_seq_before(fin_seq, state->ackno) &&
      fin_seq - state->ackno < state->cfg->recv_window) {
    state->fin_pending = true;
    state->pending_fin_seq = fin_seq;
  }
}

static void _handle_pending_fin(ctcp_state_t *state)
{
  if (state->fin_pending && state->pending_fin_seq == state->ackno) {
    state->fin_pending = false;
    state->fin_received = true;
    state->ackno++;
    conn_output(state->conn, NULL, 0);
  }
}
ctcp_state_t *ctcp_init(conn_t *conn, ctcp_config_t *cfg)
{
  if (conn == NULL)
    return NULL;

  ctcp_state_t *state = calloc(1, sizeof(ctcp_state_t));
  if (state == NULL)
    return NULL;

  state->next = state_list;
  state->prev = &state_list;
  if (state_list)
    state_list->prev = &state->next;
  state_list = state;

  state->conn = conn;
  state->cfg = cfg;
  state->seqno = 1;
  state->ackno = 1;
  state->send_base = 1;
  state->peer_window = cfg->send_window;
  state->send_queue = ll_create();
  state->recv_queue = ll_create();
  state->fin_sent = false;
  state->fin_received = false;

  return state;
}

void ctcp_destroy(ctcp_state_t *state)
{
  if (state->next)
    state->next->prev = state->prev;
  *state->prev = state->next;
  conn_remove(state->conn);

  ll_node_t *node = ll_front(state->send_queue);
  while (node != NULL) {
    ll_node_t *next = node->next;
    send_segment_t *entry = (send_segment_t *)node->object;
    free(entry->segment);
    free(entry);
    node = next;
  }
  ll_destroy(state->send_queue);
  node = ll_front(state->recv_queue);
  while (node != NULL) {
    ll_node_t *next = node->next;
    recv_segment_t *entry = (recv_segment_t *)node->object;
    free(entry->segment);
    free(entry);
    node = next;
  }
  ll_destroy(state->recv_queue);
  free(state->cfg);
  free(state);
  end_client();
}

void ctcp_read(ctcp_state_t *state)
{
  char buf[MAX_SEG_DATA_SIZE];
  while (!state->fin_sent) {
    size_t available = _send_window_available(state);
    if (available == 0)
      return;
    size_t length = available < sizeof(buf) ? available : sizeof(buf);
    int n = conn_input(state->conn, buf, length);
    fprintf(stderr,
        "[SEND] base=%u seq=%u in_flight=%u "
        "window=%u available=%zu input=%d queue=%d\n",
        state->send_base,
        state->seqno,
        state->seqno - state->send_base,
        state->peer_window,
        available,
        n,
        (int)ll_length(state->send_queue));
    if (n == 0)
      return;
    if (n < 0) {
      if (_segment_send(state, FIN | ACK, NULL, 0) == 0)
        state->fin_sent = true;
      return;
    }
    if (_segment_send(state, ACK, buf, (size_t)n) < 0) {
      perr("cannot send data segment");
      return;
    }
  }
}
void ctcp_receive(ctcp_state_t *state, ctcp_segment_t *segment, size_t len)
{
  if (_is_segment_valid(segment, len) < 0)
  {
    free(segment);
    return;
  }
  _segment_ntoh(segment);
  size_t data_len = segment->len - SEGMENT_HDR_SIZE;

  /* 1. Kiểm tra xem segment ACK có thuộc phạm vi đang chờ không */
  if ((segment->flags & ACK) &&
      (uint32_t)(segment->ackno - state->send_base) <=
      (uint32_t)(state->seqno - state->send_base)) {
    // Nếu có cập nhật lại kích thước cửa sổ và xử lý gói tin ACK
    state->peer_window = segment->window;
    _process_ack(state, segment->ackno);
  }

  /* 2. Xử lý data / FIN */
  if (data_len > 0)
    _handle_data(state, segment, data_len);
  if (segment->flags & FIN)
    _handle_fin(state, segment);

  if (data_len > 0 || (segment->flags & FIN)) {
    uint32_t old_ack = state->ackno;
    ctcp_output(state);
    
    // Nhắc lại với phía gửi dữ liệu chưa được xử lý
    if (state->ackno == old_ack)
      _send_ack(state);
  }
  free(segment);

  /* 3. Kiểm tra điều kiện đóng kết nối */
  if (_can_close(state)) {
    ctcp_destroy(state);
    return;
  }

  /* 4. Có thể đã ACK xong, đọc tiếp input nếu có */
  ctcp_read(state);
}

void ctcp_output(ctcp_state_t *state)
{
  uint32_t old_ack = state->ackno;
  ll_node_t *node;
  // Lấy Node đầu từ trong recv_queue
  while ((node = ll_front(state->recv_queue)) != NULL) {
    recv_segment_t *entry = node->object;

    // Kiểm tra xem có đúng segment đang chờ không
    if (entry->start_seq != state->ackno)
      break;
    
    // Kiểm tra kích thước trống của ứng dụng
    size_t space = conn_bufspace(state->conn);
    if (space == 0)
      break;
    
    // Kiểm tra và in dữ liệu phù hợp với cửa sổ trống
    size_t remain = entry->end_seq - entry->start_seq;
    size_t length = remain < space ? remain : space;
    size_t offset = entry->len - SEGMENT_HDR_SIZE - remain;
    int written = conn_output(state->conn, entry->segment->data + offset, length);
    if (written <= 0)
      break;
    
    // Nếu cửa sổ không đủ thì cập nhật vị trí đã in và chờ đợi
    // Loop sau để in tiếp
    entry->start_seq += written;
    state->ackno += written;
    
    // Output đến hết dữ liệu thì xoá node khỏi queue
    if (entry->start_seq == entry->end_seq) {
      ll_remove(state->recv_queue, node);
      free(entry->segment);
      free(entry);
    }
  }
  _handle_pending_fin(state);
  if (state->ackno != old_ack)
    _send_ack(state);
}

void ctcp_timer()
{
  long now = current_time();
  ctcp_state_t *state = state_list;

  while (state != NULL)
  {
    ctcp_state_t *next_state = state->next; /* state có thể bị destroy */

    /* Output may finish asynchronously, after the last received ACK. */
    if (_can_close(state)) {
      ctcp_destroy(state);
      state = next_state;
      continue;
    }

    // Lấy thông tin segment chưa ack trong queue để kiểm tra và gửi lại
    linked_list_t *queue = state->send_queue;
    ll_node_t *node = ll_front(queue);
    while (node != NULL)
    {
      send_segment_t *entry = (send_segment_t *)node->object;
      if (now - entry->sent_time > state->cfg->rt_timeout)
      {
        if (entry->rext_count >= MAX_RETRANSMIT)
        {
          perr("Peer unresponsive, tearing down");
          ctcp_destroy(state);
          break;
        }
        else
        {
          entry->segment->ackno = htonl(state->ackno);
          entry->segment->window = htons(_recv_window_available(state));
          entry->segment->cksum = 0;
          entry->segment->cksum = cksum(entry->segment, entry->len);
          if (conn_send(state->conn, entry->segment, entry->len) < 0){
            perr("retransmit failed");
          }
          entry->sent_time = current_time();
          entry->rext_count++;
        }
      }
      node = node->next;
    }
    state = next_state;
  }
}
