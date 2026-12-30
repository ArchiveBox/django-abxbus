from django.db import models


class Package(models.Model):
    name = models.CharField(max_length=255, primary_key=True)
    version = models.CharField(max_length=255)
    scan_until = models.DateTimeField(null=True)
