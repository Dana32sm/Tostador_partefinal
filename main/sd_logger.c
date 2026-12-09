#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <dirent.h>
#include <sys/stat.h>
#include "esp_vfs_fat.h"
#include "driver/sdspi_host.h"
#include "sdmmc_cmd.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"

#include "sd_logger.h"
#include "config_pines.h"
#include "shared_resources.h"
#include "data_types.h"

static const char *TAG = "SD";

#define MOUNT_POINT   "/sdcard"
#define LOG_MAX_BYTES (512 * 1024)     /* rotacion por tamano */
#define RAM_RING_LEN  256              /* retencion en RAM si la SD falla */
#define REMOUNT_MS    5000

static volatile uint32_t s_guardadas = 0, s_errores = 0, s_perdidas = 0;
static volatile bool     s_ultimo_ok = true, s_ok = false;
static volatile uint32_t s_file_idx = 1;
static uint32_t          s_last_seq = 0;
static sdmmc_card_t     *s_card = NULL;
static TaskHandle_t      s_notify = NULL;
static int64_t           s_wr_sum = 0, s_wr_max = 0;
static uint32_t          s_wr_n = 0;

/* FAT sin nombres largos: 8.3 */
static void make_path(char *p, uint32_t idx) { snprintf(p, 48, MOUNT_POINT "/L%07lu.TXT", (unsigned long)idx); }

static void asegurar_salto_final(const char *path)
{
    FILE *f = fopen(path, "r+");
    if (!f) return;
    if (fseek(f, -1, SEEK_END) == 0) {
        int c = fgetc(f);
        if (c != '\n' && c != EOF) { fseek(f, 0, SEEK_END); fputc('\n', f); }   /* linea truncada por corte */
    }
    fclose(f);
}

static bool ultimo_seq_de(uint32_t idx, uint32_t *seq)
{
    char path[48]; make_path(path, idx);
    FILE *f = fopen(path, "r");
    if (!f) return false;
    fseek(f, 0, SEEK_END);
    long sz = ftell(f), start = sz > 1024 ? sz - 1024 : 0;
    fseek(f, start, SEEK_SET);
    char buf[1025];
    size_t n = fread(buf, 1, 1024, f);
    fclose(f);
    buf[n] = 0;

    char *p = buf;
    if (start > 0) { char *nl = strchr(p, '\n'); if (!nl) return false; p = nl + 1; }
    bool found = false;
    while (*p) {
        char *nl = strchr(p, '\n');
        if (!nl) break;                                    /* linea incompleta */
        *nl = 0;
        char *s = strstr(p, "\"seq\":");
        if (s && p[0] == '{' && nl > p && *(nl - 1) == '}') { *seq = strtoul(s + 6, NULL, 10); found = true; }
        p = nl + 1;
    }
    return found;
}

static void indexar(void)
{
    uint32_t max = 0;
    DIR *d = opendir(MOUNT_POINT);
    if (d) {
        struct dirent *e;
        while ((e = readdir(d))) { unsigned i; if (sscanf(e->d_name, "L%7u.TXT", &i) == 1 && i > max) max = i; }
        closedir(d);
    }
    s_file_idx = max ? max : 1;
    char p[48]; make_path(p, s_file_idx);
    asegurar_salto_final(p);

    uint32_t seq = 0;
    if (ultimo_seq_de(s_file_idx, &seq) || (s_file_idx > 1 && ultimo_seq_de(s_file_idx - 1, &seq))) s_last_seq = seq;
    ESP_LOGI(TAG, "Archivo activo %s, ultimo seq en SD = %lu", p, (unsigned long)s_last_seq);
}

static esp_err_t montar(void)
{
    esp_vfs_fat_sdmmc_mount_config_t mount_cfg = {
        .format_if_mount_failed = false, .max_files = 4, .allocation_unit_size = 16 * 1024,
    };
    sdmmc_host_t host = SDSPI_HOST_DEFAULT();
    host.slot = SPI_HOST_ID;
    host.max_freq_khz = 10000;
    sdspi_device_config_t slot_cfg = SDSPI_DEVICE_CONFIG_DEFAULT();
    slot_cfg.gpio_cs = PIN_NUM_CS_SD;
    slot_cfg.host_id = SPI_HOST_ID;

    esp_err_t err = esp_vfs_fat_sdspi_mount(MOUNT_POINT, &host, &slot_cfg, &mount_cfg, &s_card);
    if (err != ESP_OK) { s_card = NULL; s_ok = false; return err; }
    s_ok = true;
    indexar();
    return ESP_OK;
}

esp_err_t sd_logger_init(void)
{
    esp_err_t err = montar();
    if (err != ESP_OK) ESP_LOGE(TAG, "No se pudo montar la SD (%s): se reintentara cada %d s", esp_err_to_name(err), REMOUNT_MS / 1000);
    return err;
}

bool sd_logger_disponible(void) { return s_ok; }
uint32_t sd_logger_last_seq(void) { return s_last_seq; }
void sd_logger_set_notify(TaskHandle_t t) { s_notify = t; }

void sd_logger_get_stats(bool *ultimo_ok, uint32_t *guardadas, uint32_t *errores)
{
    *ultimo_ok = s_ultimo_ok; *guardadas = s_guardadas; *errores = s_errores;
}

static void desmontar(void)
{
    s_ok = false;
    if (xSemaphoreTake(xSpiMutex, pdMS_TO_TICKS(2000)) == pdTRUE) {
        if (s_card) { esp_vfs_fat_sdcard_unmount(MOUNT_POINT, s_card); s_card = NULL; }
        xSemaphoreGive(xSpiMutex);
    }
}

static void intentar_montar(void)
{
    if (xSemaphoreTake(xSpiMutex, pdMS_TO_TICKS(2000)) != pdTRUE) return;
    esp_err_t err = montar();
    xSemaphoreGive(xSpiMutex);
    if (err == ESP_OK) ESP_LOGI(TAG, "SD (re)montada: se vacia el buffer en RAM");
}

/* 1 = escrita, 0 = reintentar luego (mutex ocupado), -1 = fallo de SD */
static int escribir(const datalog_entry_t *e)
{
    char linea[SD_LINE_MAX];
    datalog_format_json(linea, sizeof(linea), e);

    if (xSemaphoreTake(xSpiMutex, pdMS_TO_TICKS(2000)) != pdTRUE) return 0;
    int64_t t0 = esp_timer_get_time();

    char path[48]; make_path(path, s_file_idx);
    struct stat st;
    if (stat(path, &st) == 0 && st.st_size >= LOG_MAX_BYTES) {
        s_file_idx++;
        make_path(path, s_file_idx);
        ESP_LOGI(TAG, "Rotacion de archivo -> %s", path);
    }
    bool ok = false;
    FILE *f = fopen(path, "a");
    if (f) {
        ok = fprintf(f, "%s\n", linea) > 0;
        ok = (fflush(f) == 0) && ok;
        ok = (fsync(fileno(f)) == 0) && ok;        /* fsync controlado: 1 por muestra */
        ok = (fclose(f) == 0) && ok;
    }
    int64_t dt = esp_timer_get_time() - t0;
    if (!ok) s_ok = false;
    xSemaphoreGive(xSpiMutex);

    if (!ok) { s_errores++; s_ultimo_ok = false; return -1; }
    s_guardadas++; s_ultimo_ok = true; s_last_seq = e->seq;
    s_wr_sum += dt; s_wr_n++; if (dt > s_wr_max) s_wr_max = dt;
    if (s_wr_n >= 30) {
        ESP_LOGI(TAG, "tiempo de escritura SD: prom=%lld us max=%lld us (n=%lu)",
                 (long long)(s_wr_sum / s_wr_n), (long long)s_wr_max, (unsigned long)s_wr_n);
        s_wr_sum = 0; s_wr_max = 0; s_wr_n = 0;
    }
    return 1;
}

void vTaskSdWriter(void *pvParameters)
{
    static datalog_entry_t ring[RAM_RING_LEN];     /* retencion en RAM */
    int head = 0, n = 0;
    TickType_t t_try = xTaskGetTickCount();
    datalog_entry_t e;

    for (;;) {
        bool got = xQueueReceive(xSdQueue, &e, pdMS_TO_TICKS(1000)) == pdTRUE;
        if (got) {                                  /* todo pasa por el anillo: conserva el orden */
            if (n == RAM_RING_LEN) { head = (head + 1) % RAM_RING_LEN; n--; s_perdidas++;
                ESP_LOGE(TAG, "Buffer RAM lleno: se descarta la muestra mas vieja (%lu perdidas)", (unsigned long)s_perdidas); }
            ring[(head + n) % RAM_RING_LEN] = e; n++;
        }

        if (!s_ok && (xTaskGetTickCount() - t_try) >= pdMS_TO_TICKS(REMOUNT_MS)) {
            t_try = xTaskGetTickCount();
            if (s_card) desmontar();
            intentar_montar();
        }

        bool escribio = false;
        while (s_ok && n > 0) {
            int r = escribir(&ring[head]);
            if (r == 1) { head = (head + 1) % RAM_RING_LEN; n--; escribio = true; }
            else {
                if (r < 0) ESP_LOGE(TAG, "Fallo de SD (extraida?): %d muestras retenidas en RAM", n);
                break;
            }
        }
        if (escribio && s_notify) xTaskNotifyGive(s_notify);
    }
}

int sd_logger_read_batch(uint32_t *idx, long *off, char (*lines)[SD_LINE_MAX], int max_n)
{
    int n = 0;
    if (xSemaphoreTake(xSpiMutex, pdMS_TO_TICKS(1000)) != pdTRUE) return 0;
    if (s_ok) {
        if (*idx > s_file_idx) { *idx = s_file_idx; *off = 0; }
        while (n < max_n) {
            char path[48]; make_path(path, *idx);
            FILE *f = fopen(path, "r");
            bool fin = true;
            if (f) {
                fseek(f, 0, SEEK_END);
                if (*off > ftell(f)) *off = 0;
                fseek(f, *off, SEEK_SET);
                fin = false;
                while (n < max_n) {
                    char *l = lines[n];
                    if (!fgets(l, SD_LINE_MAX, f)) { fin = true; break; }
                    size_t L = strlen(l);
                    if (L == 0 || l[L - 1] != '\n') { fin = true; break; }
                    *off += L; l[L - 1] = 0; n++;
                }
                fclose(f);
            }
            if (fin) {
                if (*idx < s_file_idx) { (*idx)++; *off = 0; continue; }
                break;
            }
        }
    }
    xSemaphoreGive(xSpiMutex);
    return n;
}