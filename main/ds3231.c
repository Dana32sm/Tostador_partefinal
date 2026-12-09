#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <stdbool.h>
#include "esp_timer.h"
#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "ds3231.h"
#include "i2c_bus.h"
#include "config_pines.h"
#include "shared_resources.h"

#define REG_STATUS         0x0F
#define OSF_BIT            0x80
#define EPOCH_2026         1767225600LL
#define BUILD_UTC_OFFSET_S (5 * 3600)      /* hora de compilacion en Colombia (UTC-5) */

static const char *TAG = "DS3231";
static i2c_master_dev_handle_t s_dev;
static SemaphoreHandle_t s_snap_mutex;
static volatile bool s_osf = true;
static volatile bool s_sync_req = false;

typedef struct { time_t epoch; int64_t read_us; bool valid; } rtc_snapshot_t;
static rtc_snapshot_t s_snap = {0};

static inline uint8_t bcd2dec(uint8_t v) { return (v >> 4) * 10 + (v & 0x0F); }
static inline uint8_t dec2bcd(uint8_t v) { return ((v / 10) << 4) | (v % 10); }

/* Lee fecha/hora y el flag OSF. Valida rangos. */
static esp_err_t ds3231_read_raw(struct tm *t, bool *osf)
{
    uint8_t reg = 0x00, b[7], st = 0;
    esp_err_t err = i2c_master_transmit_receive(s_dev, &reg, 1, b, sizeof(b), 100);
    if (err != ESP_OK) return err;
    reg = REG_STATUS;
    err = i2c_master_transmit_receive(s_dev, &reg, 1, &st, 1, 100);
    if (err != ESP_OK) return err;

    t->tm_sec = bcd2dec(b[0] & 0x7F);
    t->tm_min = bcd2dec(b[1] & 0x7F);
    if (b[2] & 0x40) {
        int h = bcd2dec(b[2] & 0x1F);
        if (h == 12) h = 0;
        if (b[2] & 0x20) h += 12;
        t->tm_hour = h;
    } else {
        t->tm_hour = bcd2dec(b[2] & 0x3F);
    }
    t->tm_mday  = bcd2dec(b[4] & 0x3F);
    t->tm_mon   = bcd2dec(b[5] & 0x1F) - 1;
    t->tm_year  = bcd2dec(b[6]) + 100;
    t->tm_isdst = 0;

    if (t->tm_sec > 59 || t->tm_min > 59 || t->tm_hour > 23 ||
        t->tm_mday < 1 || t->tm_mday > 31 || t->tm_mon < 0 || t->tm_mon > 11 ||
        t->tm_year < 124 || t->tm_year > 199) {
        return ESP_ERR_INVALID_RESPONSE;
    }
    *osf = (st & OSF_BIT) != 0;
    return ESP_OK;
}

static esp_err_t write_epoch(time_t ep, bool clear_osf)
{
    struct tm t;
    gmtime_r(&ep, &t);
    uint8_t buf[8] = {0x00, dec2bcd(t.tm_sec), dec2bcd(t.tm_min), dec2bcd(t.tm_hour),
                      dec2bcd(t.tm_wday ? t.tm_wday : 7), dec2bcd(t.tm_mday),
                      dec2bcd(t.tm_mon + 1), dec2bcd(t.tm_year - 100)};
    esp_err_t err = i2c_master_transmit(s_dev, buf, sizeof(buf), 100);
    if (err == ESP_OK && clear_osf) {
        uint8_t clr[2] = {REG_STATUS, 0x00};
        err = i2c_master_transmit(s_dev, clr, sizeof(clr), 100);
    }
    return err;
}

static time_t build_epoch_utc(void)
{
    static const char *meses = "JanFebMarAprMayJunJulAugSepOctNovDec";
    char mon[4]; int d, y, hh, mm, ss;
    sscanf(__DATE__, "%3s %d %d", mon, &d, &y);
    sscanf(__TIME__, "%d:%d:%d", &hh, &mm, &ss);
    struct tm t = {.tm_sec = ss, .tm_min = mm, .tm_hour = hh, .tm_mday = d,
                   .tm_mon = (strstr(meses, mon) - meses) / 3, .tm_year = y - 1900};
    return mktime(&t) + BUILD_UTC_OFFSET_S;      /* mktime con TZ=UTC */
}

static void snap_set(time_t ep)
{
    if (xSemaphoreTake(s_snap_mutex, pdMS_TO_TICKS(500)) == pdTRUE) {
        s_snap.epoch = ep; s_snap.read_us = esp_timer_get_time(); s_snap.valid = true;
        xSemaphoreGive(s_snap_mutex);
    }
}

esp_err_t ds3231_init(void)
{
    setenv("TZ", "UTC0", 1);
    tzset();
    s_snap_mutex = xSemaphoreCreateMutex();
    if (!s_snap_mutex) return ESP_ERR_NO_MEM;

    i2c_device_config_t cfg = {
        .dev_addr_length = I2C_ADDR_BIT_LEN_7,
        .device_address  = DS3231_I2C_ADDR,
        .scl_speed_hz    = 100000,
    };
    esp_err_t err = i2c_master_bus_add_device(i2c_bus_get_handle(), &cfg, &s_dev);
    if (err != ESP_OK) return err;

    struct tm t; bool osf = true;
    bool leido = (ds3231_read_raw(&t, &osf) == ESP_OK);
    time_t build = build_epoch_utc();
    /* Solo se pisa la hora si el RTC no se pudo leer, o si OSF esta activo y la hora es
     * anterior a la compilacion. Si el RTC conserva una hora posterior (pila OK), se respeta. */
    if (!leido || (osf && mktime(&t) < build)) {
        ESP_LOGW(TAG, "RTC sin hora valida (OSF/rango): se carga la hora de compilacion; SNTP la corregira");
        if (write_epoch(build, false) == ESP_OK) leido = (ds3231_read_raw(&t, &osf) == ESP_OK);
    }
    s_osf = osf;
    if (leido) snap_set(mktime(&t));
    ESP_LOGI(TAG, "RTC listo (OSF=%d, hora %s)", (int)osf, osf ? "NO confiable aun" : "confiable");
    return ESP_OK;
}

bool ds3231_time_trusted(void) { return !s_osf; }
void ds3231_request_sync_from_system(void) { s_sync_req = true; }

int64_t ds3231_get_epoch_ms(void)
{
    rtc_snapshot_t snap = {0};
    if (xSemaphoreTake(s_snap_mutex, pdMS_TO_TICKS(500)) == pdTRUE) {
        snap = s_snap;
        xSemaphoreGive(s_snap_mutex);
    }
    if (!snap.valid) return -1;
    return (int64_t)snap.epoch * 1000 + (esp_timer_get_time() - snap.read_us) / 1000;
}

void ds3231_format_ms(int64_t ms, char *out, size_t n)
{
    if (ms < 0) { snprintf(out, n, "1970-01-01 00:00:00"); return; }
    time_t s = (time_t)(ms / 1000);
    struct tm tm_now;
    gmtime_r(&s, &tm_now);
    strftime(out, n, "%Y-%m-%d %H:%M:%S", &tm_now);
}

void ds3231_get_datetime_str(char *out, size_t n) { ds3231_format_ms(ds3231_get_epoch_ms(), out, n); }

void vTaskRtc(void *pvParameters)
{
    TickType_t xLastWake = xTaskGetTickCount();
    int fallos = 0;
    bool aviso_osf = false;

    for (;;) {
        struct tm t; bool osf = false;
        esp_err_t err = ESP_FAIL;

        if (xSemaphoreTake(xI2cMutex, pdMS_TO_TICKS(2000)) == pdTRUE) {
            if (s_sync_req) {                              /* SNTP -> RTC */
                s_sync_req = false;
                time_t sys = time(NULL);
                struct tm antes; bool o;
                time_t prev = (ds3231_read_raw(&antes, &o) == ESP_OK) ? mktime(&antes) : 0;
                if (sys > EPOCH_2026 && write_epoch(sys, true) == ESP_OK) {
                    ESP_LOGI(TAG, "SNTP: RTC ajustado. antes=%lld ahora=%lld delta=%+lld s",
                             (long long)prev, (long long)sys, (long long)(sys - prev));
                } else {
                    ESP_LOGW(TAG, "SNTP: no se pudo ajustar el RTC");
                }
            }
            err = ds3231_read_raw(&t, &osf);
            xSemaphoreGive(xI2cMutex);
        } else {
            ESP_LOGW(TAG, "Timeout esperando bus I2C");
        }

        if (err == ESP_OK) {
            fallos = 0;
            s_osf = osf;
            snap_set(mktime(&t));
            if (osf && !aviso_osf) { ESP_LOGW(TAG, "OSF activo: hora no confiable hasta SNTP"); aviso_osf = true; }
            if (!osf) aviso_osf = false;
        } else {
            ESP_LOGW(TAG, "Fallo lectura DS3231 (%s)", esp_err_to_name(err));
            if (++fallos >= 3) {                           /* recuperacion del bus I2C */
                i2c_master_bus_reset(i2c_bus_get_handle());
                fallos = 0;
                ESP_LOGW(TAG, "Bus I2C reiniciado");
            }
        }
        vTaskDelayUntil(&xLastWake, pdMS_TO_TICKS(1000));
    }
}