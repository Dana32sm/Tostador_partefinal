#ifndef SD_LOGGER_H
#define SD_LOGGER_H
#include <stdbool.h>
#include <stdint.h>
#include "esp_err.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#define SD_LINE_MAX 300

esp_err_t sd_logger_init(void);                 /* intenta montar; no es fatal si falla */
bool      sd_logger_disponible(void);
void      sd_logger_get_stats(bool *ultimo_ok, uint32_t *guardadas, uint32_t *errores);
uint32_t  sd_logger_last_seq(void);             /* ultimo seq hallado en la SD (0 si nada) */
void      sd_logger_set_notify(TaskHandle_t t); /* se avisa al reenviador tras cada escritura */

/* Lee hasta max_n lineas completas desde (archivo idx, offset off) y avanza idx/off.
 * Pasa solo al archivo siguiente si hay uno mas nuevo. Devuelve cuantas leyo. */
int sd_logger_read_batch(uint32_t *idx, long *off, char (*lines)[SD_LINE_MAX], int max_n);

void vTaskSdWriter(void *pvParameters);
#endif