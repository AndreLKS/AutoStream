variable "name_prefix" {
  type = string
}

variable "kafka_version" {
  type = string
}

variable "broker_instance_type" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "security_group_id" {
  type = string
}

variable "kms_key_arn" {
  type = string
}
