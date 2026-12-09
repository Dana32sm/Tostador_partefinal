#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "driver/spi_master.h"
#include "config_pines.h"
#include "shared_resources.h"
#include "i2c_bus.h"
#include "ds3231.h"
#include "termocuplas.h"
#include "sd_logger.h"
#include "serial_logger.h"
#include "oled_display.h"
#include "roast_control.h"
#include "web_server.h"
#include "mqtt_client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "esp_timer.h"
#include "nvs_flash.h"
#include "nvs.h"
#include "sdkconfig.h"



static const char *TAG = "MAIN";


/* Prioridades: lectura de sensores y guardado en SD son la prioridad
 * del sistema. RTC es intermedio (lo necesita el sensor). Serial y
 * OLED son las de menor prioridad: informativas, no críticas. */
#define PRIO_SENSOR  6
#define PRIO_SD      6
#define PRIO_RTC     5
#define PRIO_SERIAL  3
#define PRIO_OLED    2
#define PRIO_MQTT    3


static esp_err_t spi_bus_init(void)
{
    spi_bus_config_t bus_cfg = {
        .mosi_io_num     = PIN_NUM_MOSI,
        .miso_io_num     = PIN_NUM_MISO,
        .sclk_io_num     = PIN_NUM_CLK,
        .quadwp_io_num   = -1,
        .quadhd_io_num   = -1,
        .max_transfer_sz = 4000,
    };
    return spi_bus_initialize(SPI_HOST_ID, &bus_cfg, SPI_DMA_CH_AUTO);
}

/* ====================== Reenviador MQTT (store-and-forward desde la SD) ====================== */

#define BATCH           10
#define ACK_TIMEOUT_MS  5000
#define BACKOFF_MIN_MS  1000
#define BACKOFF_MAX_MS  30000
#define CURSOR_SAVE_MS  5000

typedef struct { uint32_t file; long off; uint32_t seq; } cursor_t;   /* hasta donde confirmo la RPi */
static cursor_t s_cur = {1, 0, 0};
static bool s_dirty = false;
static int64_t s_last_save_ms = 0;

static esp_mqtt_client_handle_t s_mqtt;
static volatile bool s_mqtt_ok = false;
static volatile int s_ids[BATCH];
static char s_lines[BATCH][SD_LINE_MAX];
static char T_CAFE[64], T_TAMBOR[64], T_STATUS[64];
static int s_backoff_ms = BACKOFF_MIN_MS;
static int64_t s_next_try_ms = 0;

static inline int64_t now_ms(void) { return esp_timer_get_time() / 1000; }

static uint32_t mqtt_fwd_load_cursor(void)
{
    nvs_handle_t h;
    if (nvs_open("fwd", NVS_READONLY, &h) == ESP_OK) {
        size_t sz = sizeof(s_cur);
        cursor_t tmp;
        if (nvs_get_blob(h, "cursor", &tmp, &sz) == ESP_OK && sz == sizeof(tmp)) s_cur = tmp;
        nvs_close(h);
    }
    ESP_LOGI(TAG, "Cursor: archivo=%lu off=%ld ultimo seq confirmado=%lu",
             (unsigned long)s_cur.file, s_cur.off, (unsigned long)s_cur.seq);
    return s_cur.seq;
}

static void cursor_guardar(bool force)
{
    if (!s_dirty) return;
    if (!force && (now_ms() - s_last_save_ms) < CURSOR_SAVE_MS) return;
    nvs_handle_t h;
    if (nvs_open("fwd", NVS_READWRITE, &h) == ESP_OK) {
        nvs_set_blob(h, "cursor", &s_cur, sizeof(s_cur));
        nvs_commit(h);
        nvs_close(h);
        s_dirty = false;
        s_last_save_ms = now_ms();
    }
}

static void mqtt_event_handler(void *arg, esp_event_base_t base, int32_t id, void *data)
{
    esp_mqtt_event_handle_t ev = (esp_mqtt_event_handle_t)data;
    switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED:
        s_mqtt_ok = true;
        s_backoff_ms = BACKOFF_MIN_MS;
        esp_mqtt_client_publish(s_mqtt, T_STATUS, "online", 0, 1, 1);   /* birth retenido */
        ESP_LOGI(TAG, "MQTT conectado");
        break;
    case MQTT_EVENT_DISCONNECTED:
        s_mqtt_ok = false;
        ESP_LOGW(TAG, "MQTT_EVENT_DISCONNECTED: se reintenta con backoff");
        break;
    case MQTT_EVENT_PUBLISHED:                       /* PUBACK recibido (QoS 1) */
        for (int i = 0; i < BATCH; i++) if (s_ids[i] == ev->msg_id) s_ids[i] = 0;
        break;
    case MQTT_EVENT_ERROR:
        ESP_LOGW(TAG, "MQTT_EVENT_ERROR");
        break;
    default: break;
    }
}

static bool linea_valida(const char *l, uint32_t *seq)
{
    size_t L = strlen(l);
    if (L < 20 || l[0] != '{' || l[L - 1] != '}') return false;
    const char *s = strstr(l, "\"seq\":");
    if (!s) return false;
    *seq = strtoul(s + 6, NULL, 10);
    return true;
}

static int pendientes(int sent) { int c = 0; for (int i = 0; i < sent; i++) if (s_ids[i]) c++; return c; }

static void reconectar_con_backoff(void)
{
    if (now_ms() < s_next_try_ms) return;
    ESP_LOGI(TAG, "Reintentando MQTT (espera actual %d ms)", s_backoff_ms);
    esp_mqtt_client_reconnect(s_mqtt);
    s_next_try_ms = now_ms() + s_backoff_ms;
    s_backoff_ms = s_backoff_ms * 2 > BACKOFF_MAX_MS ? BACKOFF_MAX_MS : s_backoff_ms * 2;
}

/* No es static: la llama web_server.c al obtener IP */
void mqtt_fwd_net_up(void) { s_backoff_ms = BACKOFF_MIN_MS; s_next_try_ms = 0; }

/* Unico publicador: lee la SD en orden y solo avanza el cursor tras el PUBACK de TODO el lote.
 * QoS 1 = "al menos una vez": los duplicados los absorbe UNIQUE(device_id, seq) en SQLite. */
static void vTaskMqtt(void *pv)
{
    for (;;) {
        if (!s_mqtt_ok) { reconectar_con_backoff(); vTaskDelay(pdMS_TO_TICKS(500)); continue; }

        uint32_t idx = s_cur.file; long off = s_cur.off;
        int n = sd_logger_read_batch(&idx, &off, s_lines, BATCH);
        if (n == 0) {
            cursor_guardar(false);
            ulTaskNotifyTake(pdTRUE, pdMS_TO_TICKS(2000));
            continue;
        }

        memset((void *)s_ids, 0, sizeof(s_ids));
        int sent = 0; bool fallo = false; uint32_t max_seq = s_cur.seq;
        for (int i = 0; i < n; i++) {
            uint32_t seq;
            if (!linea_valida(s_lines[i], &seq)) { ESP_LOGW(TAG, "Linea corrupta en SD, se omite"); continue; }
            const char *topic = strstr(s_lines[i], "\"sensor\":\"CAFE\"") ? T_CAFE : T_TAMBOR;
            int id = esp_mqtt_client_publish(s_mqtt, topic, s_lines[i], 0, 1, 0);
            if (id <= 0) { fallo = true; break; }
            s_ids[sent++] = id;
            if (seq > max_seq) max_seq = seq;
        }

        int64_t t0 = now_ms();
        while (!fallo && pendientes(sent) > 0 && (now_ms() - t0) < ACK_TIMEOUT_MS && s_mqtt_ok)
            vTaskDelay(pdMS_TO_TICKS(20));

        if (!fallo && pendientes(sent) == 0) {
            s_cur.file = idx; s_cur.off = off; s_cur.seq = max_seq; s_dirty = true;
            cursor_guardar(false);
            if (n == BATCH) vTaskDelay(pdMS_TO_TICKS(100));   /* limite de tasa del backlog */
        } else {
            ESP_LOGW(TAG, "Sin PUBACK completo (%d pendientes): se reenvia el lote", pendientes(sent));
            vTaskDelay(pdMS_TO_TICKS(1000));
        }
    }
}

static esp_err_t mqtt_fwd_start(void)
{
    snprintf(T_CAFE,   sizeof(T_CAFE),   "tostador/%s/datos/cafe",   CONFIG_TOSTADOR_DEVICE_ID);
    snprintf(T_TAMBOR, sizeof(T_TAMBOR), "tostador/%s/datos/tambor", CONFIG_TOSTADOR_DEVICE_ID);
    snprintf(T_STATUS, sizeof(T_STATUS), "tostador/%s/status",       CONFIG_TOSTADOR_DEVICE_ID);

    esp_mqtt_client_config_t cfg = {
        .broker.address.uri = CONFIG_TOSTADOR_MQTT_URI,
        .credentials.username = CONFIG_TOSTADOR_MQTT_USER,
        .credentials.client_id = CONFIG_TOSTADOR_DEVICE_ID,
        .credentials.authentication.password = CONFIG_TOSTADOR_MQTT_PASS,
        .session.keepalive = 30,
        .session.disable_clean_session = true,
        .session.last_will = { .topic = T_STATUS, .msg = "offline", .msg_len = 7, .qos = 1, .retain = 1 },
        .network.disable_auto_reconnect = true,      /* el backoff lo maneja vTaskMqtt */
        .network.timeout_ms = 5000,
    };
    s_mqtt = esp_mqtt_client_init(&cfg);
    if (!s_mqtt) return ESP_FAIL;
    esp_mqtt_client_register_event(s_mqtt, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_err_t err = esp_mqtt_client_start(s_mqtt);
    if (err != ESP_OK) return err;

    TaskHandle_t th = NULL;
    xTaskCreate(vTaskMqtt, "mqtt_task", 4096, NULL, PRIO_MQTT, &th);
    sd_logger_set_notify(th);                        /* la SD avisa tras cada escritura */
    return ESP_OK;
}

void app_main(void)
{

    esp_err_t r = nvs_flash_init();
    if (r == ESP_ERR_NVS_NO_FREE_PAGES || r == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        nvs_flash_erase();
        r = nvs_flash_init();
    }
    ESP_ERROR_CHECK(r);

    if (!shared_resources_init()) {
        ESP_LOGE(TAG, "No se pudieron crear mutex/colas");
        return;
    }


    /* --- Bus I2C: DS3231 + OLED --- */
    ESP_ERROR_CHECK(i2c_bus_init());
    ESP_ERROR_CHECK(ds3231_init());
    ESP_ERROR_CHECK(oled_display_init());


    /* --- Bus SPI: MAX6675 (con mux CD4052) + microSD --- */
    ESP_ERROR_CHECK(spi_bus_init());
    ESP_ERROR_CHECK(termocuplas_init());
    ESP_ERROR_CHECK(roast_control_init());


    if (sd_logger_init() != ESP_OK) {
        ESP_LOGW(TAG, "Continuando sin SD: los datos solo saldrán por serial/OLED");
    }

        /* seq continuo tras reinicio/corte: max(ultimo seq en SD, ultimo seq confirmado en NVS) + 1 */
    uint32_t a = sd_logger_last_seq(), b = mqtt_fwd_load_cursor();
    shared_seq_set_next((a > b ? a : b) + 1);


    /* --- Tareas --- */
    xTaskCreate(vTaskSensorTermocuplas,"sensor_task", 4096, NULL, PRIO_SENSOR, NULL);
    xTaskCreate(vTaskSdWriter,"sd_task",     8192, NULL, PRIO_SD,     NULL);
    xTaskCreate(vTaskRtc, "rtc_task",    4096, NULL, PRIO_RTC,    NULL);
    xTaskCreate(vTaskSerialSender,"serial_task", 3072, NULL, PRIO_SERIAL, NULL);
    xTaskCreate(vTaskOled,    "oled_task",   4096, NULL, PRIO_OLED,   NULL);
    xTaskCreate(vTaskRoast,  "roast_task", 3072, NULL, 4, NULL);

     if (web_server_init() != ESP_OK) {
        ESP_LOGW(TAG, "WiFi/web no disponible: el sistema sigue funcionando sin pagina");
    } else {
        mqtt_fwd_start();
    }
}
