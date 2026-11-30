# -----------------------------------------------------------------------------
# infra/compute/variables.tf
# Interruptores y tamaños. Los límites del Learner Lab son:
#   - máquinas de tamaño máximo "large"
#   - máximo 9 instancias y 32 vCPU prendidas a la vez
# Pasarse puede DESACTIVAR la cuenta, por eso hay validaciones abajo.
# -----------------------------------------------------------------------------

variable "crear_generador" {
  description = "true = prende la EC2 que genera los 30 GB y los sube a S3"
  type        = bool
  default     = false
}

variable "crear_emr" {
  description = "true = prende el clúster EMR"
  type        = bool
  default     = false
}

variable "zona" {
  description = "Zona de disponibilidad (subred por defecto de esa zona)"
  type        = string
  default     = "us-east-1a"
}

variable "tipo_instancia_generador" {
  type    = string
  default = "m5.large" # 2 vCPU, 8 GB

  validation {
    condition     = can(regex("\\.(nano|micro|small|medium|large)$", var.tipo_instancia_generador))
    error_message = "El Learner Lab solo permite tamaños hasta 'large'."
  }
}

variable "tipo_instancia_emr" {
  type    = string
  default = "m4.large" # el que recomienda el Readme del Learner Lab

  validation {
    condition     = can(regex("\\.(nano|micro|small|medium|large)$", var.tipo_instancia_emr))
    error_message = "El Learner Lab solo permite tamaños hasta 'large'."
  }
}

variable "nodos_core" {
  description = "Nodos core del clúster (además del primario)"
  type        = number
  default     = 4

  validation {
    # 1 primario + core + (posible EC2 generadora) debe quedar <= 9 instancias
    condition     = var.nodos_core >= 1 && var.nodos_core <= 6
    error_message = "Usa entre 1 y 6 nodos core para no pasar el límite de 9 instancias / 32 vCPU."
  }
}

variable "emr_release" {
  description = "Versión de EMR (emr-7.5.0 trae Spark 3.5)"
  type        = string
  default     = "emr-7.5.0"
}
