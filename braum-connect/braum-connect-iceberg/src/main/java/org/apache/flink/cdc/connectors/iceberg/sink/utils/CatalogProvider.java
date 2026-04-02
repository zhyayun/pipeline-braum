package org.apache.flink.cdc.connectors.iceberg.sink.utils;


import org.apache.flink.runtime.security.SecurityConfiguration;
import org.apache.flink.runtime.security.modules.HadoopModule;
import org.apache.flink.runtime.security.modules.SecurityModule;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import java.util.Objects;

public class CatalogProvider {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogProvider.class);

    public static Catalog buildIcebergCatalog(String catalogName, Map<String, String> catalogOptions) {
        //type: hadoop
        Configuration hadoopConf = new Configuration();
        String hadoopConfDir = catalogOptions.get("hadoop-conf-dir");
        LOG.info("hadoopConfDir: {}", hadoopConfDir);
        if (Objects.nonNull(hadoopConfDir)) {
            hadoopConf.addResource(new Path(hadoopConfDir, "core-site.xml"));
            hadoopConf.addResource(new Path(hadoopConfDir, "hdfs-site.xml"));
            hadoopConf.setBoolean(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHORIZATION, true);
            hadoopConf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION, "kerberos");
        }

        String krb5Conf = catalogOptions.get("java.security.krb5.conf");
        System.setProperty("java.security.krb5.conf", krb5Conf);
        String principal = catalogOptions.get("security.kerberos.login.principal");
        String keytab = catalogOptions.get("security.kerberos.login.keytab");
        try {
            UserGroupInformation.setConfiguration(hadoopConf);
            UserGroupInformation.loginUserFromKeytab(principal, keytab);
            UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
            LOG.info("kerberos认证成功: {}", ugi);
            return doAs(ugi, () -> CatalogUtil.buildIcebergCatalog(catalogName, catalogOptions, hadoopConf));
        } catch (Exception e) {
            LOG.error("Failed to build iceberg catalog.", e);
            throw new RuntimeException(e);
        }
    }

    public static <T> T doAs(UserGroupInformation ugi, PrivilegedExceptionAction<T> action) throws Exception {
        return ugi.doAs(action);
    }
}
