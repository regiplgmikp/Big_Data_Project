# -----------------------------------------------------------------------------
# infra/compute/main.tf
# Recursos TEMPORALES: la EC2 generadora y el clúster EMR.
# Se crean y se destruyen en cada sesión del Learner Lab:
#
#   terraform apply   -var="crear_generador=true"   # generar los 30 GB
#   terraform apply   -var="crear_emr=true"         # procesar con Spark
#   terraform destroy                               # apagar todo al terminar
#
# No se crean roles de IAM (el Learner Lab no lo permite): se usan los que
# ya existen (LabInstanceProfile, EMR_DefaultRole, EMR_EC2_DefaultRole).
# -----------------------------------------------------------------------------

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = "us-east-1"
}

# --- Datos que ya existen en la cuenta ----------------------------------------

data "aws_caller_identity" "actual" {}

# El bucket lo creó infra/base; aquí solo lo buscamos.
data "aws_s3_bucket" "datos" {
  bucket = "mibici-bigdata-${data.aws_caller_identity.actual.account_id}"
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnet" "default" {
  vpc_id            = data.aws_vpc.default.id
  availability_zone = var.zona
  default_for_az    = true
}

# Imagen más reciente de Amazon Linux 2023 (trae Python 3 y AWS CLI)
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

locals {
  bucket = data.aws_s3_bucket.datos.bucket
}

# --- Scripts que se suben a S3 -----------------------------------------------
# Terraform los vuelve a subir si cambian (etag = huella del archivo).

resource "aws_s3_object" "generador" {
  for_each = toset(["mibici.py", "generar_datos.py", "requirements.txt"])

  bucket = local.bucket
  key    = "scripts/generador/${each.value}"
  source = "${path.module}/../../data_generador/${each.value}"
  etag   = filemd5("${path.module}/../../data_generador/${each.value}")
}

resource "aws_s3_object" "pipeline" {
  bucket = local.bucket
  key    = "scripts/spark/pipeline_batch.py"
  source = "${path.module}/../../spark/pipeline_batch.py"
  etag   = filemd5("${path.module}/../../spark/pipeline_batch.py")
}

# =============================================================================
# 1) EC2 GENERADORA
# =============================================================================
# Al arrancar instala Faker y boto3, baja los scripts y genera los datos
# directo a S3. Cuando termina, SE APAGA SOLA para no gastar presupuesto.
# Bitácora: /var/log/generador.log (entra con Session Manager para verla).

resource "aws_instance" "generador" {
  count = var.crear_generador ? 1 : 0

  ami                                  = data.aws_ssm_parameter.al2023.value
  instance_type                        = var.tipo_instancia_generador
  subnet_id                            = data.aws_subnet.default.id
  associate_public_ip_address          = true
  iam_instance_profile                 = "LabInstanceProfile"
  key_name                             = "vockey"
  instance_initiated_shutdown_behavior = "stop"

  root_block_device {
    volume_size = 30
    volume_type = "gp3"
  }

  user_data = <<-EOF
    #!/bin/bash
    set -e
    dnf install -y python3-pip
    pip3 install faker boto3
    mkdir -p /opt/generador
    aws s3 cp s3://${local.bucket}/scripts/generador/ /opt/generador/ --recursive
    cd /opt/generador
    nohup bash -c "python3 -u generar_datos.py --bucket ${local.bucket} --salida /opt/generador/datos \
      && echo TERMINADO && shutdown -h now" > /var/log/generador.log 2>&1 &
  EOF

  tags = {
    Name     = "mibici-generador"
    Proyecto = "proyecto-final-big-data"
  }

  depends_on = [aws_s3_object.generador]
}

# =============================================================================
# 2) CLÚSTER EMR
# =============================================================================
# 1 nodo primario + N nodos core, todos m4.large.
# Si se queda 1 hora sin trabajos, se apaga solo (auto_termination_policy).

resource "aws_emr_cluster" "spark" {
  count = var.crear_emr ? 1 : 0

  name          = "mibici-spark"
  release_label = var.emr_release
  applications  = ["Spark"]
  service_role  = "EMR_DefaultRole"
  log_uri       = "s3://${local.bucket}/logs/emr/"

  # El clúster sigue vivo aunque no tenga steps (los mandamos nosotros)
  keep_job_flow_alive_when_no_steps = true
  termination_protection            = false

  auto_termination_policy {
    idle_timeout = 3600 # segundos
  }

  ec2_attributes {
    subnet_id        = data.aws_subnet.default.id
    instance_profile = "EMR_EC2_DefaultRole"
    key_name         = "vockey"
  }

  master_instance_group {
    instance_type = var.tipo_instancia_emr
    ebs_config {
      size                 = 32
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.tipo_instancia_emr
    instance_count = var.nodos_core
    ebs_config {
      size                 = 64
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  tags = {
    Proyecto = "proyecto-final-big-data"
  }

  depends_on = [aws_s3_object.pipeline]
}

# --- Salidas -----------------------------------------------------------------

output "bucket" {
  value = local.bucket
}

output "generador_instance_id" {
  value = try(aws_instance.generador[0].id, null)
}

output "emr_cluster_id" {
  value = try(aws_emr_cluster.spark[0].id, null)
}
