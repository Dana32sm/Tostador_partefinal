#ifndef DS3231_H
#define DS3231_H

#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>
#include "esp_err.h"

/* Agrega el DS3231 al bus I2C (creado por i2c_bus_init()). Guarda UTC. */
esp_err_t ds3231_init(void);

/* Epoch UTC en ms (RTC + tiempo transcurrido desde la ultima lectura). -1 si no hay hora. */
int64_t ds3231_get_epoch_ms(void);

/* "YYYY-MM-DD HH:MM:SS" (UTC) a partir de epoch ms. */
void ds3231_format_ms(int64_t ms, char *out, size_t n);
void ds3231_get_datetime_str(char *out, size_t n);

/* false mientras el flag OSF este activo (hora no confiable hasta que SNTP la ajuste). */
bool ds3231_time_trusted(void);

/* Lo llama el callback de SNTP: vTaskRtc escribe la hora del sistema en el RTC. */
void ds3231_request_sync_from_system(void);

/* Tarea: lee el DS3231 cada 1 s (con xI2cMutex) y actualiza el timestamp interno. */
void vTaskRtc(void *pvParameters);

#endif /* DS3231_H */