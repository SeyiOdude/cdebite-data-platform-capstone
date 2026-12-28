module "network" {
  source = "../../modules/network"

  name_prefix = "cdebite-dev"
  vpc_cidr    = "10.20.0.0/16"

  private_subnets = {
    a = {
      cidr  = "10.20.10.0/24"
      az_id = "eun1-az1"
    }

    b = {
      cidr  = "10.20.20.0/24"
      az_id = "eun1-az2"
    }

    c = {
      cidr  = "10.20.30.0/24"
      az_id = "eun1-az3"
    }
  }
}


module "storage" {
  source = "../../modules/storage"

  bucket_name = "cdebite-data-lake-000000000000-eu-north-1"
}

module "iam" {
  source = "../../modules/iam"

  name_prefix          = "cdebite-dev"
  data_lake_bucket_arn = module.storage.bucket_arn
}

#Integrating the module into dev environment

module "redshift" {
  source = "../../modules/redshift"

  name_prefix   = "cdebite-dev"
  vpc_id        = module.network.vpc_id
  subnet_ids    = module.network.private_subnet_ids
  copy_role_arn = module.iam.redshift_copy_role_arn

  base_capacity = 4
  max_capacity  = 8

  depends_on = [module.iam]
}