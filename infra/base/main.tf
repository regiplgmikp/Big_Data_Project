# -----------------------------------------------------------------------------
# infra/base/main.tf
# Recursos permanentes del proyecto: el bucket de S3 donde viven los datos.
# Este folder NO se destruye entre sesiones del Learner Lab.
# -----------------------------------------------------------------------------

# 1) Qué versión de Terraform y del proveedor de AWS usamos
terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

# 2) Conexión con AWS
#    Usa las credenciales de ~/.aws/credentials (perfil "default"),
#    que hay que actualizar cada vez que inicias una sesión del Learner Lab.
provider "aws" {
  region = "us-east-1"
}

# 3) Consultamos el ID de la cuenta para que el nombre del bucket sea único
#    (los nombres de bucket son únicos en TODO AWS, no solo en tu cuenta).
data "aws_caller_identity" "actual" {}

# 4) El bucket
resource "aws_s3_bucket" "datos" {
  bucket = "mibici-bigdata-${data.aws_caller_identity.actual.account_id}"

  # Protección: Terraform se niega a borrar este bucket aunque alguien
  # corra "terraform destroy" aquí. Tus 30 GB no se pierden por accidente.
  lifecycle {
    prevent_destroy = true
  }

  tags = {
    Proyecto = "proyecto-final-big-data"
  }
}

# 5) Imprime el nombre del bucket al terminar, para copiarlo después
output "nombre_bucket" {
  value = aws_s3_bucket.datos.bucket
}