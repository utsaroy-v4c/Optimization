package com.recvue.delivery

import com.databricks.dbutils_v1.DBUtilsHolder.dbutils
import com.google.gson.Gson
import com.recvue.general.{DBObj, RecVueCallBackObj, utility}
import com.recvue.general.utility.{coreConcUpd, genLogFile, readCloud, uploadFileToObjectStorage}
import com.recvue.general.utility._
import com.recvue.turbo.OraToDeltaSync.refreshOrderDeliveriesAll
import com.springml.sftp.client.SFTPClient
import oracle.cloud.storage._
import org.apache.http.client.methods.HttpPost
import org.apache.http.conn.ssl.{NoopHostnameVerifier, SSLConnectionSocketFactory, TrustStrategy}
import org.apache.http.entity.StringEntity
import org.apache.http.impl.client.{CloseableHttpClient, HttpClients}
import org.apache.http.ssl.SSLContextBuilder
import org.apache.http.util.EntityUtils
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.Column
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types.DecimalType

import java.io._
import java.net.URL
import java.security.cert.X509Certificate
import java.sql.{Connection, DriverManager, PreparedStatement}
import java.text.SimpleDateFormat
import java.util.{Calendar, HashMap, Properties}
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import scala.collection.JavaConversions._
import scala.sys.process._
import scala.io.Codec

// case class AdorbCallBackObject(jobConcReqId: Long, jobStatus: Boolean, jobStatusMsg: String, totalcount: Integer, successcount: Integer, errorcount: Integer)

// case class DBObject(dbUrl: String, dbUserName: String, dbPassword: String, sqlContext: SparkSession)

// case class ParentReqObject(logFileName: String, outFileName: String, endPoint: String)

// case class SFTPObject(sftpHost: String, sftpUserName: String, sftpPassword: String, sftpPort: java.math.BigDecimal, sftpFilePath: String)

// case class SourceObject(billRunFlag: String, dateFormat: String) //ADGIT-9046


object Delivery_Import_v4c {
  def main(args: Array[String]): Unit = {
    println("Number of " + args.length + " argument(s)")
    var argsPassed: Array[String] = null
    if (args.length > 1) {
      println("args.length is more than one")
      argsPassed = args
    } else {
      argsPassed = args(0).split(" ") //For JSON passed from callback
    }

    var totalCount: Integer = 0
    var successCount: Integer = 0
    var errorCount: Integer = 0
    var logFileName: String = ""
    var outFileName: String = ""
    argsPassed.foreach(argsPassed => println(argsPassed))
    val master = argsPassed(0)
    var jobConcReqId: Long = argsPassed(1).toInt
    var jobStatus: Boolean = argsPassed(2).toBoolean
    var jobStatusMsg: String = argsPassed(3)

    var dbUserName: String = argsPassed(4)
    var dbKey: String = argsPassed(5)
    var dbHost: String = argsPassed(6)
    val url = argsPassed(7)
    val getTokenUrl = argsPassed(8)
    val fileName = argsPassed(9)
    val tenantid = argsPassed(10)
    val importType = argsPassed(11)
    var batchNumber = ""
    var source = "1"
    if (argsPassed.length >= 13) {
      source = argsPassed(12)
      if ("null".equals(source)) {
        source = "1"
      }
    }
    if (argsPassed.length >= 14) {
      batchNumber = argsPassed(13)
    }
    var auth = ""
    println("source123412: " + source)
    var dateFormat = "yyyy-MM-dd"
    var billRunFlag = "N" //ADGIT-9046
    val dateFormat1 = if (dateFormat == "DD-MON-YYYY") {
      "dd-MMM-yyyy"
    } else if (dateFormat == "YYYY-MON-DD") {
      "yyyy-MMM-dd"
    } else if (dateFormat == "YY-MON-DD") {
      "yy-MMM-dd"
    } else if (dateFormat == "DD-MON-YY") {
      "dd-MMM-yy"
    } else {
      dateFormat
    }
      var dbKeyName: String = dbKey.replaceAll("-", "_")

    //val dbKeyName = "recvue_dev.deviris_dlt"
    val pstime = Calendar.getInstance().getTimeInMillis
    val spark = SparkSession.builder()
      .appName("Delivery_Import")
      .config("spark.master", master)
      .config("spark.speculation", false)

      .config("spark.dynamicAllocation.enabled", "true")
      .config("spark.dynamicAllocation.minExecutors", "1")  // Start with just 1 executor
      .config("spark.dynamicAllocation.maxExecutors", "50") // Scale up to 50 if needed
      .config("spark.dynamicAllocation.initialExecutors", "2") // Start small
      .config("spark.dynamicAllocation.executorIdleTimeout", "60s") // Release idle executors quickly
      .config("spark.dynamicAllocation.cachedExecutorIdleTimeout", "300s")
      .config("spark.dynamicAllocation.shuffleTracking.enabled", "true")
      
      // OPTIMIZATION: Adaptive Query Execution (Spark 3.x)
      // Dynamically optimizes joins, partitions, and skew handling
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "1")
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
      .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
      .config("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "true")
      
      // OPTIMIZATION: Broadcast threshold - let more joins be broadcast
      .config("spark.sql.autoBroadcastJoinThreshold", "100MB")
      
      // OPTIMIZATION: Shuffle partitions - let AQE decide dynamically
      .config("spark.sql.shuffle.partitions", "200") // AQE will coalesce as needed
      
      // OPTIMIZATION: Memory management
      .config("spark.memory.fraction", "0.8")
      .config("spark.memory.storageFraction", "0.3")
      .config("spark.memory.offHeap.enabled", "true")
      .config("spark.memory.offHeap.size", "2g")
      
      // OPTIMIZATION: Network and locality
      .config("spark.locality.wait", "0")
      .config("spark.reducer.maxSizeInFlight", "96m")
      .config("spark.shuffle.file.buffer", "1m")
      .config("spark.shuffle.sort.bypassMergeThreshold", "200")
      
      // OPTIMIZATION: SQL optimizations
      .config("spark.sql.codegen.wholeStage", "true")
      .config("spark.sql.codegen.factoryMode", "CODEGEN_ONLY")
      .config("spark.sql.inMemoryColumnarStorage.compressed", "true")
      .config("spark.sql.inMemoryColumnarStorage.batchSize", "100000")
      .config("spark.sql.files.maxPartitionBytes", "134217728") // 128MB
      .config("spark.sql.files.openCostInBytes", "4194304") // 4MB
      
      // OPTIMIZATION: Partition overwrite mode
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      
      // OPTIMIZATION: Join optimization
      .config("spark.sql.join.preferSortMergeJoin", "false") // Prefer broadcast when possible
      .getOrCreate()

    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "100MB")
    //spark.conf.set("spark.driver.maxResultSize", "3g") // For Performance Tuning
    //spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    /* val sc = spark.sparkContext
     sc.setCheckpointDir("/tmp")*/

    import spark.implicits._

    Logger.getLogger("org").setLevel(Level.OFF)
    Logger.getLogger("akka").setLevel(Level.OFF);
    Logger.getLogger("org").setLevel(Level.ERROR)
    println("Creating Spark Context")
    println("jobConcReqId = " + jobConcReqId + ", jobStatus= " + jobStatus + ", jobStatusMsg=" + jobStatusMsg)
    var dbPassword: String = dbutils.secrets.get(scope = dbKey, key = "password")

    val connectionProperties = new Properties()
    connectionProperties.put("user", dbUserName)
    connectionProperties.put("password", dbPassword)
    connectionProperties.put("url", dbHost)
    connectionProperties.put("driver", "oracle.jdbc.OracleDriver")
    connectionProperties.put("fetchsize", "100000")
    connectionProperties.put("numPartitions", "10")

    val conn = spark.sparkContext.broadcast(connectionProperties)
    val dbObj = DBObj(jobConcReqId, dbHost, dbUserName, dbPassword, conn.value, spark)
    val sc = spark.sparkContext
    val emptySchema: StructType = StructType(Nil)
    var ierrorDF: DataFrame = spark.createDataFrame(sc.emptyRDD[Row], emptySchema)
    val sqlContext = spark
    val errCodeQry =
      s"""(select etl.ERROR_CODE, etl.ERROR_CODE || ': ' || etl.ERROR_MESSAGE AS ERROR_MESSAGE
         |from error_codes e, error_codes_tl etl
         |where e.error_source='DI' AND e.enabled_flag='Y'
         |AND e.error_code=etl.error_code) ERROR_CODES""".stripMargin
    val errCodeDF = spark.read.jdbc(dbHost, errCodeQry, conn.value)
    val errMap = errCodeDF.map(r => r.getString(0) -> r.getString(1)).collect().toMap
    val coreLanguage: String = spark.read.jdbc(dbHost, utility.coreCurrentRqtQry(jobConcReqId), conn.value).first().getString(0)

    try {
      val dbObject = new DBObject(dbHost, dbUserName, dbPassword, sqlContext)
      val parentReqObject = getLogFileName(dbObject, jobConcReqId)
      logFileName = parentReqObject.logFileName
      outFileName = parentReqObject.outFileName
      println("logFileName ==>  " + logFileName + "   outFileName ==> " + outFileName)
      println("1.1 Step 1 " + Calendar.getInstance().getTime())
      var inputDF: DataFrame = null;
      val stime = Calendar.getInstance().getTimeInMillis

      val deliveryImpColDF = spark.read.jdbc(dbHost, "adorb.DELIVERY_IMPORT_COLUMN", connectionProperties)
      deliveryImpColDF.createOrReplaceTempView("deliveryImpColDFTbl")
      // context enhancement
      val intgSrcsConfigQry = s"""(SELECT * FROM INTG_SOURCES_CONFIG WHERE  SOURCE_ID = $source) INTG_SOURCES_CONFIG"""
      val intgSrcsConfigDF = spark.read.jdbc(dbHost, intgSrcsConfigQry, conn.value)
      val contextName = intgSrcsConfigDF.select(coalesce($"CONTEXT_NAME", lit("Not"))).first().getString(0)

      val isBatch: Boolean = if ("BATCH".equals(importType)) true else false

      if (isBatch) {
        println("Reading user_tab_columns table")
        var utcDF = spark.read.jdbc(dbHost, "user_tab_columns", connectionProperties).select("COLUMN_NAME", "TABLE_NAME")
        utcDF = utcDF.filter("TABLE_NAME = 'ORDER_DELIVERIES_IFACE'")
        utcDF.createOrReplaceTempView("utcTbl")
      }

      val qry = if (isBatch) {
        println("Reading columns for IFACE")
        s"""(select ic.column_name, utc.COLUMN_NAME COLUMN_DISPLAY_NAME
           |from deliveryImpColDFTbl ic,
           |      utcTbl utc
           |WHERE ic.COLUMN_NAME = utc.COLUMN_NAME
           |AND utc.table_name = 'ORDER_DELIVERIES_IFACE'
           |AND IMPORT_ENABLE ='Y' AND SOURCE_ID = $source
           |order by  IMPORT_INDEX)""".stripMargin
      } else {
        println("Reading columns for CLOUD/SFTP")
        s"""(SELECT COLUMN_NAME,COLUMN_DISPLAY_NAME FROM deliveryImpColDFTbl where IMPORT_ENABLE = 'Y' AND SOURCE_ID = $source)"""
      }

      val dataDF = spark.sql(qry)
      dataDF.cache()
      val ds = dataDF.rdd.map(r => r(0).toString() -> r(1).toString()).collect().toMap
      val lineds = dataDF.rdd.map(_.getString(1)).collect().toList
      val rds = dataDF.rdd.map(r1 => r1(1).toString() -> r1(0).toString()).collect().toMap
      val disds = dataDF.rdd.map(r2 => r2(1).toString()).collect()
      val colds = dataDF.rdd.map(r3 => r3(0).toString()).collect()

      if ("SFTP".equals(importType)) {
        def getCurrentDirectory = new java.io.File(".").getCanonicalPath

        println("getCurrentDirectory = " + getCurrentDirectory)

        try {
          val sftpObject = getSFTPObject(dbObject, parentReqObject.endPoint)
          val sftpClient = new SFTPClient(null, sftpObject.sftpUserName, sftpObject.sftpPassword, sftpObject.sftpHost, sftpObject.sftpPort.intValue);
          println("Copying " + fileName + " to " + getCurrentDirectory)
          val copiedFilePath = sftpClient.copy(fileName, getCurrentDirectory)
          println("copiedFilePath " + copiedFilePath)
          val sftpFile = getFileName(fileName)

          dbutils.fs.cp("file:/databricks/driver/" + sftpFile, "/recvue/sftp/" + sftpFile)

          inputDF = broadcast(spark.read.option("header", "true").csv("/recvue/sftp/" + sftpFile).withColumn("uniqueID", monotonically_increasing_id()))
          // write original file to cloud storage

          val DBKey = spark.read.jdbc(dbHost, utility.dbKey, conn.value).select("DB_KEY").first().getString(0)
          println("DBKey :" + DBKey)
          val sc = spark.sparkContext
          println(s"${jobConcReqId} - Log File: $logFileName Out File : $outFileName")
          try{
          if (!inputDF.head(1).isEmpty && null != logFileName) {

            val dbfsLogPath = "/recvue/sftp/" + sftpFile
            val fileSize = dbutils.fs.ls(dbfsLogPath).head.size
            val SftpInputStream: InputStream = sc.binaryFiles(dbfsLogPath).first()._2.open()
            println(s"${jobConcReqId} - Uploading log file to Cloud")
            uploadFileToObjectStorage(DBKey, SftpInputStream, sftpFile, fileSize)

            println(s"${jobConcReqId} - Uploaded log file to Cloud")
          }
          } catch {
            case ex: Exception => println(s"${jobConcReqId} - Exception # " + ex.fillInStackTrace())
          }
          // write original file to cloud storage

          /*val storageQuery =
            s"""(SELECT suc.identity_domain,scc.container_url,suc.user_name,suc.password,scc.container
                                FROM storage_user_credentials suc,storage_container_credentials scc, core_concurrent_programs ccp
                               WHERE ccp.storage_container = suc.container
                                 AND ccp.storage_container = scc.container
                                 AND ccp.concurrent_program_name = 'DELIVERIES_UPLOAD'
                              ) storage """

          val stgDF = spark.read.format("jdbc").option("dbtable", storageQuery).options(conn.value).load()
          stgDF.cache()

          val containerService = stgDF.select("identity_domain").collectAsList().get(0).getString(0)
          val containerUserName = stgDF.select("user_name").collectAsList().get(0).getString(0)
          val containerPassword = stgDF.select("password").collectAsList().get(0).getString(0)
          val containerServiceURL = stgDF.select("container_url").collectAsList().get(0).getString(0)
          var container = stgDF.select("container").collectAsList().get(0).getString(0)
          println("write to cloud storage containerUserName " + containerUserName)
          println("write to cloud storage containerService " + containerService + " containerServiceURL " + containerServiceURL)
          var myConfig = new CloudStorageConfig();
          myConfig.setServiceName(containerService)
            .setUsername(containerUserName)
            .setPassword(containerPassword.toCharArray())
          try {
            myConfig.setServiceUrl(containerServiceURL)
          } catch {
            case ex: Exception => {
              println("Exception" + ex.fillInStackTrace())
            }
          }
          println("done creation of cloud storage config ")
          var myConnection = CloudStorageFactory.getStorage(myConfig);
          println("done myConnection of cloud storage config ")
          try {
            var fis = new BufferedInputStream(new FileInputStream(sftpFile))
            println("done BufferedInputStream of cloud storage config ")
            myConnection.storeObject(container, sftpFile, "text/csv", fis);
            println("done storeObject to cloud storage config ")
            fis.close();
          } catch {
            case ex: Exception => {
              println("Exception" + ex.fillInStackTrace())
            }
          }
          // end of write original file to cloud storage
*/
        } catch {
          /*case ex: Exception => {
            println("Exception Stack Trace: " + ex.fillInStackTrace())
            println("Exception String: " + ex.toString())
            jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
            jobStatus = false
            val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
            println("Deleting local Input/Out/Log files: " + delStatus)
            val adorbCallBackObject = new AdorbCallBackObject(jobConcReqId, jobStatus, "Excetpion " + ex.fillInStackTrace(), totalCount, 0, 0)
            executeAdorbCallbackPOST(adorbCallBackObject, url)
          }*/
          case ex: Exception =>
            println("Exception : " + ex.fillInStackTrace())
            jobStatus = false
            //jobStatusMsg = ex.fillInStackTrace().toString
            jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
            if (master != "local") {
              utility.genLogFile(jobConcReqId, dbObj, totalCount, successCount, errorCount, ierrorDF, logFileName, outFileName)
            }
            coreConcUpd(dbObj, successCount, errorCount)
            auth = utility.getAuthentication(dbHost, conn.value, spark)
            val CallBackObject = RecVueCallBackObj(jobConcReqId, jobStatus, jobStatusMsg, totalCount, successCount, errorCount)
            utility.execCallbackPOST(CallBackObject, url, getTokenUrl, auth)
            println("-------------End time : " + Calendar.getInstance().getTime + "---------------")
        }
        println("SFTP File Read complete")
      } else if ("DATABRICKS".equals(importType)) {
        println(s" - Step 1 - Reading file from DBFS : " + Calendar.getInstance().getTime)
        inputDF = spark.read
          .option("header", "true")
          .option("inferschema", "false")
          .csv(s"file:/dbfs/FileStore/tables/${fileName}")
          .withColumn("uniqueID", monotonically_increasing_id())
      } else if ("LOCAL".equals(importType)) {
        println(s"- Step 1 - Reading file from local : " + Calendar.getInstance().getTime)
        inputDF = spark.read
          .format("csv")
          .option("header", "true")
          .option("inferSchema", "false")
          .load(fileName)
          .withColumn("uniqueID", monotonically_increasing_id())
      } else if ("CLOUD".equals(importType)) {
        //val sftpFile = getFileName(fileName)
        inputDF = readCloud(dbObj: DBObj, fileName , null)
        /*
        val storage_query =
          s"""(SELECT scc.identity_domain,scc.container_url,scc.container_key,scc.container
                                FROM storage_container_credentials scc,core_concurrent_programs ccp
                               WHERE ccp.storage_container = scc.container
                                 AND ccp.concurrent_program_name = 'DELIVERIES_UPLOAD'
                              ) storage """

        var connDB = new HashMap[String, String]
        connDB.put("driver", "oracle.jdbc.OracleDriver");
        connDB.put("url", dbHost);
        connDB.put("dbtable", storage_query);
        connDB.put("numPartitions", "10");
        connDB.put("fetchsize", "100000")
        connDB.put("user", dbUserName)
        connDB.put("password", dbPassword)

        val storageDF = sqlContext.read.format("jdbc").options(connDB).load()
        storageDF.cache()

        var tm = (System.currentTimeMillis() / 1000) + 30000;
        var key = storageDF.select("container_key").collectAsList().get(0).getString(0)
        var identityDomain = storageDF.select("identity_domain").collectAsList().get(0).getString(0)
        var container = storageDF.select("container").collectAsList().get(0).getString(0)
        var cldurl = storageDF.select("container_url").collectAsList().get(0).getString(0)

        var udata = "GET" + "\n" + tm + "\n" + "/v1/" + identityDomain + "/" + container + "/" + fileName;
        var sig = calculateRFC2104HMAC(udata, key);
        println("read from cloud storage ===>  " + sig)
        cldurl = cldurl + "/v1/" + identityDomain + "/" + container + "/" + fileName + "?temp_url_sig=" + sig + "&temp_url_expires=" + tm;

        println("Cloud URL : " + cldurl)

        println("-----------------------------URL Content-----------------------------------------------------------")
        import scala.io.Source
        //val data = Source.fromURL(new URL(cldurl))
        //val data1 = data.getLines
        val data = Source.fromURL(cldurl)(Codec("windows-1252"))

        val data1 = data.getLines().toList
        data.close()
        println("Creating and writing data to file")
        println("Creating directory: " + dbutils.fs.mkdirs(s"/tmp/${jobConcReqId}/"))
        val file = new java.io.File(s"/dbfs/tmp/${jobConcReqId}/inputFile.csv")

        println("PAth of the file : " + file.getAbsolutePath)

        val writer = new PrintWriter(new FileOutputStream(file, false))

        val newLine = System.getProperty("line.separator")
        for (line <- data1) {
          println("Line : " + line)
          writer.write(line + newLine)
        }
        writer.flush()
        writer.close()
        println("Written data to file successfully")

        inputDF = spark.read.option("header", "true").csv(s"file:/dbfs/tmp/${jobConcReqId}/inputFile.csv")
          .withColumn("uniqueID", monotonically_increasing_id())*/
        // inputDF.show()
      } else if (isBatch) {
        val qryCols = lineds.mkString(", ")
        val finalQry = s"""(SELECT IFACE_ID, $qryCols FROM adorb.ORDER_DELIVERIES_IFACE WHERE BATCH_NUMBER = $batchNumber) input_qry"""
        //val finalQry = s"""(SELECT $qryCols FROM adorb.order_lines_iface) input_qry"""
        println(s"Final Query: \n $finalQry")
        inputDF = spark.read.jdbc(dbHost, finalQry, connectionProperties)
          .withColumn("uniqueID", monotonically_increasing_id())
      }

      val arrayList = inputDF.columns
      if (!isBatch) {
        println("Columns from CSV file " + arrayList.mkString(" "))
        println("Step 1 " + Calendar.getInstance().getTime())
        println("length  " + arrayList.length + " disds " + disds.length)
        if (disds.length == (arrayList.length - 1)) {
          for (xx <- 0 to arrayList.length - 2) {
            if (!disds.contains(arrayList(xx))) {
              println("The columns in the table and csv file does not match " + arrayList(xx))
              val rawErrorMsg = errMap.getOrElse("DI-COLS-0001", "The columns in the table and csv file does not match.")
              jobStatusMsg = rawErrorMsg.replace(":colval", arrayList(xx))
              println("jobStatusMsg=" + jobStatusMsg)

              var errorDFC = Seq(jobStatusMsg).toDF("message")
              val CpErrorDF = errorDFC.withColumn("ERROR_MESSAGE", lit(jobStatusMsg))
                .withColumn("ERROR_CODE", lit("DI-COLS-0001"))
                .withColumn("MODULE", lit("BILLING"))
                .withColumn("IDENTIFIER_SOURCE", lit("DELIVERY IMPORT"))
                .withColumn("PROCESS", lit("DELIVERY_IMPORT")) //IDENTIFIER_SOURCE
                .withColumn("EXCEPTION_SOURCE", lit("Spark"))
                .withColumn("RESOLVED", lit("N"))
                .withColumn("LANGUAGE", lit(coreLanguage))
                .select($"MODULE", $"PROCESS", $"EXCEPTION_SOURCE", lit(tenantid).alias("TENANT_ID"), lit(jobConcReqId).alias("REQUEST_ID"), lit("Pre-process Exceptions").alias("EXCEPTION_STAGE"), $"ERROR_MESSAGE", $"ERROR_CODE", $"LANGUAGE", $"RESOLVED").distinct()
                .withColumn("CREATION_DATE", current_timestamp())
                .withColumn("LAST_UPDATE_DATE", current_timestamp())
                .withColumn("CREATED_BY", lit(-1))
                .withColumn("LAST_UPDATED_BY", lit(-1))
              CpErrorDF.cache()

              if (!CpErrorDF.head(1).isEmpty) {
                insertCoreProcessExceptions(spark, dbHost, conn.value, CpErrorDF)
              }
              //  writeErrorLog(jobConcReqId, "The columns in the table and csv file does not match", spark, sqlContext, sftpClient, sftpObject.sftpFilePath + "/" + parentReqObject.logFileName)
              val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
              println("Deleting local Input/Out/Log files: " + delStatus)
              /*updCoreConc(dbHost, dbUserName, dbPassword, successCount, errorCount, logFileName, jobConcReqId)
              val adorbCallBackObject1 = new AdorbCallBackObject(jobConcReqId, false, "The columns configured in the table does not match csv file", totalCount, successCount, errorCount)
              executeAdorbCallbackPOST(adorbCallBackObject1, url)*/
              coreConcUpd(dbObj, successCount, errorCount)
              auth = utility.getAuthentication(dbHost, conn.value, spark)
              val CallBackObject1 = RecVueCallBackObj(jobConcReqId, false, "The columns configured in the table does not match csv file", totalCount, successCount, errorCount)
              utility.execCallbackPOST(CallBackObject1, url, getTokenUrl, auth)
              return
              //System.exit(1)
            }
          }
        } else {
          println("The number of columns in the table and csv file does not match ")
          val rawErrorMsg = errMap.getOrElse("DI-COLS-0002", "The number of columns in the table and csv file does not match ")
          jobStatusMsg = rawErrorMsg
          println("jobStatusMsg=" + jobStatusMsg)

          var errorDFC = Seq(jobStatusMsg).toDF("message")
          val CpErrorDF = errorDFC.withColumn("ERROR_MESSAGE", lit(jobStatusMsg))
            .withColumn("ERROR_CODE", lit("DI-COLS-0002"))
            .withColumn("MODULE", lit("BILLING"))
            .withColumn("IDENTIFIER_SOURCE", lit("DELIVERY IMPORT"))
            .withColumn("PROCESS", lit("DELIVERY_IMPORT")) //IDENTIFIER_SOURCE
            .withColumn("EXCEPTION_SOURCE", lit("Spark"))
            .withColumn("RESOLVED", lit("N"))
            .withColumn("LANGUAGE", lit(coreLanguage))
            .select($"MODULE", $"PROCESS", $"EXCEPTION_SOURCE", lit(tenantid).alias("TENANT_ID"), lit(jobConcReqId).alias("REQUEST_ID"), lit("Pre-process Exceptions").alias("EXCEPTION_STAGE"), $"ERROR_MESSAGE", $"ERROR_CODE", $"LANGUAGE", $"RESOLVED").distinct()
            .withColumn("CREATION_DATE", current_timestamp())
            .withColumn("LAST_UPDATE_DATE", current_timestamp())
            .withColumn("CREATED_BY", lit(-1))
            .withColumn("LAST_UPDATED_BY", lit(-1))
          CpErrorDF.cache()

          if (!CpErrorDF.head(1).isEmpty) {
            insertCoreProcessExceptions(spark, dbHost, conn.value, CpErrorDF)
          }
          // writeErrorLog(jobConcReqId, "The number of columns in the table and csv file does not match", spark, sqlContext, sftpClient, sftpObject.sftpFilePath + "/" + parentReqObject.logFileName)
          val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
          println("Deleting local Input/Out/Log files: " + delStatus)
          /*updCoreConc(dbHost, dbUserName, dbPassword, successCount, errorCount, logFileName, jobConcReqId)
          val adorbCallBackObject1 = new AdorbCallBackObject(jobConcReqId, false, "The number of columns configured in the table does not match csv file", totalCount, successCount, errorCount)
          executeAdorbCallbackPOST(adorbCallBackObject1, url)*/
          coreConcUpd(dbObj, successCount, errorCount)
          auth = utility.getAuthentication(dbHost, conn.value, spark)
          val CallBackObject1 = RecVueCallBackObj(jobConcReqId, false, "The number of columns configured in the table does not match csv file", totalCount, successCount, errorCount)
          utility.execCallbackPOST(CallBackObject1, url, getTokenUrl, auth)
          return
          //System.exit(1)
        }
      }

      inputDF.createOrReplaceTempView("inputTbl")
      totalCount = inputDF.count().toInt;
      println("inputTbl count:" + totalCount)
      inputDF.show(false)


      if (totalCount > 0) {
        var Sduration = Calendar.getInstance().getTimeInMillis
        val orderLineQer = s"""(select ora_hash(l.ORDER_ID, 11) as part_key,l.BILLING_CHANNEL_ID, l.ORDER_ID, l.LINE_ID, l.ORG_ID, l.TENANT_ID, l.EFFECTIVE_START_DATE, l.EFFECTIVE_END_DATE, l.UOM, l.INTENT,l.UNIT_PRICE LINE_PRICE, oha.CURRENCY,oha.PRICE_LIST_ID PRICE_LIST,l.BILLING_FREQUENCY from adorb.order_lines_all l, order_header_all oha where l.order_id = oha.order_id and NVL(oha.CR,'N') <> 'Y' and oha.ORIG_ORDER_ID is null) order_lines_all"""
        val orderLineDF = spark.read.jdbc(dbHost, orderLineQer, columnName = "part_key", lowerBound = 0, upperBound = 11, numPartitions = 12, conn.value)
        orderLineDF.cache()
        println("orderLineDF records : " + orderLineDF.count() + " Time : " + Calendar.getInstance().getTime())
        var Eduration = Calendar.getInstance().getTimeInMillis
        println("orderLineDF Time taken : " + (Eduration - Sduration) / 1000.0)

        Sduration = Calendar.getInstance().getTimeInMillis
        val orderHeaderDF = orderLineDF.select("ORDER_ID", "CURRENCY").distinct()
        println("orderHeaderDF records : " + orderHeaderDF.count() + " Time : " + Calendar.getInstance().getTime())
        Eduration = Calendar.getInstance().getTimeInMillis
        println("orderHeaderDF Time taken : " + (Eduration - Sduration) / 1000.0)

        val priceListQry = s"""(select PRICE_LIST_ID,LIST_TYPE_CODE from adorb.price_list_headers)"""
        val priceListDF = spark.read.jdbc(dbHost,priceListQry,conn.value)
        priceListDF.createOrReplaceTempView("price_list_view")

        val profile_options = s"""(SELECT profile_option_name,profile_option_value from profile_option_values) profiles """

        println("Step 1 - Get profile options for Usage Turbo : " + Calendar.getInstance().getTime)
        val profileOptions = spark.read.jdbc(dbHost, profile_options, connectionProperties).collect.map(r => r(0) -> r(1)).toMap
        val usage_turbo_profile = profileOptions.getOrElse("Usage Turbo", "N")
        val revEventFlag =  profileOptions.getOrElse("Revenue Event Flag", "N")

        val costMgtFlag =  profileOptions.getOrElse("Revenue - Cost Management Enabled", "No")
        val revAccrFlag =  profileOptions.getOrElse("Revenue - Accrual Required", "N")
        val standardPricing = profileOptions.getOrElse("Standard Pricing", "N")
        val AutoPopulatePricingCostingFlags = profileOptions.getOrElse("Usage Auto Populate Pricing and Costing Flags", "N")

		val billRunSubsetReprocessFlag =  profileOptions.getOrElse("Bill Run Subset Reprocessing", "N")
		
		println("Step 1.1 - Get profile options for Bill Run Subset Reprocessing: " + Calendar.getInstance().getTime)
		println(billRunSubsetReprocessFlag)
        Sduration = Calendar.getInstance().getTimeInMillis
        var deliveriesDF = spark.emptyDataFrame
        try {
          val date1 = ds.getOrElse("DELIVERY_DATE_FROM", null) //to_date(unix_timestamp($"LINE_ST_DT", "yyyy-MM-dd").cast("timestamp"))
          val date_from_min = spark.sql(s"""select date_format(min(cast(UNIX_TIMESTAMP($date1,'$dateFormat1') as timestamp)), '$dateFormat1') from inputTbl""").collectAsList().get(0).getString(0)
          //spark.sql("select min(cast(UNIX_TIMESTAMP(" + date1 + ",'" + dateFormat + "') as timestamp)) from inputTbl").collectAsList().get(0).getString(0)
          val date_from_max = spark.sql(s"""select date_format(max(cast(UNIX_TIMESTAMP($date1,'$dateFormat1') as timestamp)), '$dateFormat1') from inputTbl""").collectAsList().get(0).getString(0) //spark.sql("select max(cast(UNIX_TIMESTAMP(" + date1 + ",'" + dateFormat + "') as timestamp)) from inputTbl").collectAsList().get(0).getString(0)
          //val date_from_max = spark.sql("select max(" + date1 + ") from inputTbl").collectAsList().get(0).getString(0)

          println(s"date_from_min : $date_from_min")
          println(s"date_from_max : $date_from_max")
          val deliveriesQer = s"""(select DELIVERY_ID, DELIVERED_QUANTITY, BILLING_SCH_ID, DELIVERY_STATUS, ORDER_ID, LINE_ID, ORG_ID, TENANT_ID, DELIVERY_DATE_FROM, DELIVERY_DATE_TO, DELIVERY_REFERENCE, SOURCE, PAYMENT_STATUS,SUPPLIER_SITE_ID,PAY_ORG_ID,PAY_CURRENCY,BATCH_NUMBER from adorb.ORDER_DELIVERIES_ALL where nvl(COPY_FLAG,'N') = 'N' and delivery_date_from between to_date('$date_from_min', '$dateFormat') and to_date('$date_from_max', '$dateFormat')) ORDER_DELIVERIES_ALL"""

          if (usage_turbo_profile == "Y") {
            // Refresh Order deleivries_all Delta
            val progrmRunId = Seq(0).toDF("val").withColumn("programrunid", unix_timestamp()).select('programrunid).collect()(0)(0).toString()
            println("progrmRunId" + progrmRunId)
            val deliverDelParms = Map("oracle-url" -> dbHost, "oracle-user" -> dbUserName, "oracle-password" -> dbPassword, "turboDB" -> dbKey.toLowerCase.replaceAll("-", "_"), "request_id" -> progrmRunId)
            println("-----------refreshOrderDeliveriesAll started-------------")
            refreshOrderDeliveriesAll(deliverDelParms)
            println("-----------refreshOrderDeliveriesAll ended-------------")
            println(s"deliveriesQer : $deliveriesQer")
            var inputDF_1 = inputDF
            if (ds.contains("BILLING_CHANNEL_ID"))
              inputDF_1 = inputDF.withColumn("BILLING_LINE_CHANNEL", col(ds.getOrElse("BILLING_CHANNEL_ID", "BILLING_CHANNEL_ID")))
            else inputDF_1 = inputDF.withColumn("BILLING_LINE_CHANNEL", lit("BILLING_CHANNEL_ID"))

            val inputFileLineDF = orderLineDF.select($"ORDER_ID", $"part_key",$"LINE_PRICE",$"PRICE_LIST", $"BILLING_CHANNEL_ID".alias("BILLING_LINE_CHANNEL")).alias('a)
              .join(inputDF_1.select($"BILLING_LINE_CHANNEL").alias('b), Seq("BILLING_LINE_CHANNEL"))
              .select($"ORDER_ID", $"part_key")
              .distinct().repartition(5, $"part_key").cache()
            inputFileLineDF.show(10)
            inputFileLineDF.createOrReplaceTempView("inputFileLineIdTbl")
            val delDltaQryDF = spark.sql(s"select dlt.* from ${dbKeyName}.ORDER_DELIVERIES_ALL_delta dlt, inputFileLineIdTbl inp where dlt.ORDER_ID = inp.ORDER_ID  AND nvl(COPY_FLAG,'N') = 'N' ").distinct().repartition(10, $"part_key").cache()
            deliveriesDF = delDltaQryDF.alias("d")
              .join(orderLineDF.alias("o"), $"d.ORDER_ID" === $"o.ORDER_ID" && $"d.LINE_ID" === $"o.LINE_ID" )
              .select($"d.*", $"o.LINE_PRICE", $"o.PRICE_LIST")
              .distinct()
              .repartition(8)
              .cache()
            //spark.read.jdbc(dbHost, deliveriesQer, conn.value).repartition(8)
          } else {
            val deliveriesQryDF = spark.read.jdbc(dbHost, deliveriesQer, conn.value).repartition(8).cache()
            deliveriesDF = deliveriesQryDF.alias("d")
              .join(orderLineDF.alias("o"), $"d.ORDER_ID" === $"o.ORDER_ID" && $"d.LINE_ID" === $"o.LINE_ID")
              .select($"d.*", $"o.LINE_PRICE", $"o.PRICE_LIST")
              .distinct()
              .repartition(8)
              .cache()

          }

        } catch {
          case ex: Exception => {
            println("Exception: " + ex.fillInStackTrace())
            jobStatusMsg = ex.fillInStackTrace().toString
            jobStatus = false
            val logSchema = StructType(StructField("jobId", StringType, true) :: StructField("process", StringType, true)
              :: StructField("status", StringType, true) :: StructField("message", StringType, true) :: Nil)
            val errorLog = Seq(Row(lit(jobConcReqId).toString(), "Spark Processor", lit(jobStatus).toString(), lit(jobStatusMsg).toString()))
            val errorLogDF = sqlContext.createDataFrame(spark.sparkContext.parallelize(errorLog), logSchema)

            val sc = spark.sparkContext
            val reqId = dbObj.reqId
            errorLogDF
              .coalesce(1)
              .write
              .format("com.databricks.spark.csv")
              .option("header", "true")
              .option("batchsize", "60000")
              .mode("overwrite")
              .save(s"/tmp/${reqId}/log")

            val logPath = s"/dbfs/tmp/${reqId}/log/"
            val r = """.*\.csv""".r
            val logPartFile = new java.io.File(logPath).listFiles.toList filter { s => r.findFirstIn(s.toString).isDefined }
            val logFile = logPartFile.head
            println(s"${jobConcReqId} - Renaming log part file to log file: " + dbutils.fs.cp("file:" + logFile, s"file:/dbfs/tmp/${reqId}/logFile.csv"))

            val dbfsLogPath = s"dbfs:/tmp/${reqId}/logFile.csv"
            val fileSize = dbutils.fs.ls(dbfsLogPath).head.size
            val logInputStream: InputStream = sc.binaryFiles(dbfsLogPath).first()._2.open()

            println(s"${jobConcReqId} - Uploading log file to Cloud")
            uploadFileToObjectStorage(dbKey, logInputStream, logFileName, fileSize)
            println(s"${jobConcReqId} - Uploaded log file to Cloud")
           /*
            val storageQuery =
              s"""(SELECT suc.identity_domain,scc.container_url,suc.user_name,suc.password,scc.container
                                FROM storage_user_credentials suc,storage_container_credentials scc, core_concurrent_programs ccp
                               WHERE ccp.storage_container = suc.container
                                 AND ccp.storage_container = scc.container
                                 AND ccp.concurrent_program_name = 'DELIVERIES_UPLOAD'
                              ) storage """

            var connDB = new HashMap[String, String]
            connDB.put("driver", "oracle.jdbc.OracleDriver");
            connDB.put("url", dbHost);
            connDB.put("dbtable", storageQuery);
            connDB.put("numPartitions", "100");
            connDB.put("fetchsize", "100000")
            connDB.put("user", dbUserName)
            connDB.put("password", dbPassword)


            val stgDF = spark.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
            stgDF.cache()

            val containerService = stgDF.select("identity_domain").collectAsList().get(0).getString(0)
            val containerUserName = stgDF.select("user_name").collectAsList().get(0).getString(0)
            val containerPassword = stgDF.select("password").collectAsList().get(0).getString(0)
            val containerServiceURL = stgDF.select("container_url").collectAsList().get(0).getString(0)
            var container = stgDF.select("container").collectAsList().get(0).getString(0)
            val r = """.*\.csv""".r
            var myConfig = new CloudStorageConfig();
            myConfig.setServiceName(containerService)
              .setUsername(containerUserName)
              .setPassword(containerPassword.toCharArray())
            try {
              myConfig.setServiceUrl(containerServiceURL)
            } catch {
              case ex: Exception => {
                println("Exception" + ex.printStackTrace())
              }
            }
            var myConnection = CloudStorageFactory.getStorage(myConfig);
            //if (!errorLogDF.head(1).isEmpty) {
            errorLogDF.coalesce(1).write.format("com.databricks.spark.csv")
              .option("header", "true")
              .option("batchsize", "60000")
              .mode("overwrite").save(s"/recvue-dev_new/logs/${jobConcReqId}/")

            val path = s"/dbfs/recvue-dev_new/logs/${jobConcReqId}/"

            val part_file = new java.io.File(path).listFiles.toArray filter { s => r.findFirstIn(s.toString).isDefined }
            val file = part_file.head

            println(dbutils.fs.cp("file:" + file, s"file:/dbfs/recvue-dev_new/logs/${jobConcReqId}/logFile.csv"))

            println("write to cloud storage containerUserName " + containerUserName)
            println("write to cloud storage containerService " + containerService + " containerServiceURL " + containerServiceURL)
            try {
              var fis = new BufferedInputStream(new FileInputStream(s"/dbfs/recvue-dev_new/logs/${jobConcReqId}/logFile.csv"))
              println("done BufferedInputStream of cloud storage config ")
              myConnection.storeObject(container, logFileName, "text/csv", fis)
              println("done storeObject to cloud storage config ")
              fis.close();
            } catch {
              case ex: Exception => {
                println("Exception" + ex.printStackTrace())
              }
            }
            //}
            println(url)
            val delStatus = dbutils.fs.rm(s"dbfs:/tmp/recvue-dev_new/logs/${jobConcReqId}/", true)
            println("Deleting local Input/Out/Log files: " + delStatus)*/
            /*val adorbCallBackObject1 = new AdorbCallBackObject(jobConcReqId, false, jobStatusMsg, totalCount, successCount, errorCount)
            executeAdorbCallbackPOST(adorbCallBackObject1, url)*/
            auth = utility.getAuthentication(dbHost, conn.value, spark)
            val CallBackObject1 = RecVueCallBackObj(jobConcReqId, false, jobStatusMsg, totalCount, successCount, errorCount)
            utility.execCallbackPOST(CallBackObject1, url, getTokenUrl, auth)
            return
          }
        }
        deliveriesDF.show(2)
        println("deliveriesDF Partitions : +deliveriesDF.rdd.getNumPartitions+ deliveriesDF records : " + deliveriesDF.count() + " Time : " + Calendar.getInstance().getTime())
        Eduration = Calendar.getInstance().getTimeInMillis
        println("deliveriesDF Time taken : " + (Eduration - Sduration) / 1000.0)

        Sduration = Calendar.getInstance().getTimeInMillis

        Eduration = Calendar.getInstance().getTimeInMillis
        println("deliveryImpColDF Time taken : " + (Eduration - Sduration) / 1000.0)

        Sduration = Calendar.getInstance().getTimeInMillis
        val businessUnitsQer = s"""(select ORG_ID,NAME from adorb.business_units) business_units"""
        val businessUnitsDF = spark.read.jdbc(dbHost, businessUnitsQer, connectionProperties)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val legalEntityQer = s"""(select legal_entity_id from adorb.legal_entity) legal_entity"""
        val legalEntityDF = spark.read.jdbc(dbHost, legalEntityQer, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val coreCurrenciesQer = s"""(select currency_code as currency_cd from adorb.core_currencies) core_currencies"""
        val coreCurrenciesDF = spark.read.jdbc(dbHost, coreCurrenciesQer, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val corelookupQer = s"""(select lookup_code from adorb.core_lookup_values where lookup_type = 'UOM') core_lookup_values"""
        val coreLookupValuesDF = spark.read.jdbc(dbHost, corelookupQer, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis
        println("coreLookupValuesDF Time taken : " + (Eduration - Sduration) / 1000.0)

        Sduration = Calendar.getInstance().getTimeInMillis
        val sourcelookupQer = s"""(select LOOKUP_CODE, MEANING from adorb.core_lookup_values where lookup_type = 'BILLING_CHANNEL') source_lookup_values"""
        val sourceLookupValuesDF = spark.read.jdbc(dbHost, sourcelookupQer, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val costStatusQer = s"""(select LOOKUP_CODE, MEANING from adorb.core_lookup_values where lookup_type = 'DELIVERY_PAYMENT_STATUS') cost_status_values"""
        val costStatusDF = spark.read.jdbc(dbHost, costStatusQer, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val costLineTypeQer = s"""(select LOOKUP_CODE COST_LINE_TYPE_CODE, MEANING COST_LINE_TYPE_MEANING from adorb.core_lookup_values where lookup_type = 'COST_LINE_TYPE') cost_line_values"""
        val costLineTypeDF = spark.read.jdbc(dbHost, costLineTypeQer, conn.value)
        val costLineTypeds = costLineTypeDF.rdd.map(r => r(1).toString() -> r(0).toString()).collect().toMap
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val revLineTypeQer = s"""(select LOOKUP_CODE REVENUE_LINE_TYPE_CODE, MEANING REVENUE_LINE_TYPE_MEANING from adorb.core_lookup_values where lookup_type = 'COST_LINE_TYPE') revenue_accur_values"""
        val revLineTypeDF = spark.read.jdbc(dbHost, revLineTypeQer, conn.value)
        val revLineTypeds = revLineTypeDF.rdd.map(r => r(1).toString() -> r(0).toString()).collect().toMap
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val costComponentsQry = s"""(select COST_COMP_NAME,DEFAULT_VALUE from rev_cost_components where COST_SOURCE = 'USAGES' and ACTIVE = 'Y') cust_component_names"""
        val costComponents = spark.read.jdbc(dbHost, costComponentsQry, conn.value)
        val costComponentsDF = costComponents.select("COST_COMP_NAME")
        val defaultCCDF = costComponents.filter($"DEFAULT_VALUE" === "Y")
        val defaultCC = defaultCCDF.collect()(0).getAs[String]("COST_COMP_NAME")
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val custAccSiteQry = s"""(select ORIG_SYSTEM_REFERENCE_VALUE, SITE_NUMBER, CUST_ACCOUNT_ID from adorb.cust_acct_sites_all where purpose = 'SELL_TO') cust_account_sites_v"""
        val custAccountsSitesDF = spark.read.jdbc(dbHost, custAccSiteQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val custAccountsQry = s"""(select ACCOUNT_NUMBER, ORIG_SYSTEM_REFERENCE_VALUE, CUST_ACCOUNT_ID from adorb.cust_accounts) cust_accounts"""
        val custAccountsDF = spark.read.jdbc(dbHost, custAccountsQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis
        println("custAccountsDF Time taken : " + (Eduration - Sduration) / 1000.0)

        Sduration = Calendar.getInstance().getTimeInMillis
        val productMasteQry = s"""(select ORG_ID PROD_ORG_ID, ITEM_NAME from adorb.product_master_all) product_master_all"""
        val productMasterDF = spark.read.jdbc(dbHost, productMasteQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val currencyQry = s"""(select CURRENCY_CODE, nvl(PRECISION, 2) as PRECISION from adorb.CORE_CURRENCIES_VL) CORE_CURRENCIES_VL"""
        val currencyQryDF = spark.read.jdbc(dbHost, currencyQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val orderCapsGrpQry = s"""(select order_id, line_id, ord_caps_id from adorb.order_caps_grp ) order_caps_grp"""
        val orderCapsGrpDF = spark.read.jdbc(dbHost, orderCapsGrpQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val orderCapsQry = s"""(select ord_caps_id, start_date, end_date, order_id, line_id from adorb.order_caps ) order_caps"""
        val orderCapsDF = spark.read.jdbc(dbHost, orderCapsQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val supplierQry = s"""(select SUPPLIER_ID, SUPPLIER_NAME, START_DATE, NVL(END_DATE,TO_DATE('31-12-4712','DD-MM-YYYY')) END_DATE, STATUS from adorb.SUPPLIERS where STATUS = 'A') SUPPLIERS"""
        val suppDF = spark.read.jdbc(dbHost, supplierQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val vendorSiteQry = s"""(select VENDOR_SITE_CODE, SUPPLIER_ID, SUPPLIER_SITE_ID, ORG_ID SUPP_ORG_ID, START_DATE, NVL(END_DATE,TO_DATE('31-12-4712','DD-MM-YYYY')) END_DATE, STATUS from adorb.SUPPLIER_SITES_ALL where STATUS = 'A') SUPPLIER_SITES_ALL"""
        val vendorSiteDF = spark.read.jdbc(dbHost, vendorSiteQry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
        val coreCurrencyqry = s"""(select name,currency_code from adorb.currency_v where tenant_id = '${tenantid}') currency_v"""
        val coreCurrencyDF = spark.read.jdbc(dbHost, coreCurrencyqry, conn.value)
        Eduration = Calendar.getInstance().getTimeInMillis

        Sduration = Calendar.getInstance().getTimeInMillis
/*        val errCodeQry =
          s"""(select etl.ERROR_CODE, etl.ERROR_CODE || ': ' || etl.ERROR_MESSAGE AS ERROR_MESSAGE
             |from error_codes e, error_codes_tl etl
             |where e.error_source='DI' AND e.enabled_flag='Y'
             |AND e.error_code=etl.error_code) ERROR_CODES""".stripMargin
        val errCodeDF = spark.read.jdbc(dbHost, errCodeQry, conn.value)
        val errMap = errCodeDF.map(r => r.getString(0) -> r.getString(1)).collect().toMap*/

        Eduration = Calendar.getInstance().getTimeInMillis

        val etime = Calendar.getInstance().getTimeInMillis
        println("Reading db tables Time taken : " + (etime - stime) / 1000.0)


        orderLineDF.createOrReplaceTempView("orderLinesTbl")
        orderHeaderDF.createOrReplaceTempView("orderHeaderTbl")
        deliveriesDF.createOrReplaceTempView("orderDeliveriesTbl")
        businessUnitsDF.createOrReplaceTempView("businessUnitsDFTbl")
        legalEntityDF.createOrReplaceTempView("legalEntityDFTbl")
        coreCurrenciesDF.createOrReplaceTempView("coreCurrenciesDFTbl")
        coreLookupValuesDF.createOrReplaceTempView("coreLookupValuesDFTbl")
        custAccountsSitesDF.createOrReplaceTempView("custAccountsSitesDFTbl")
        custAccountsDF.createOrReplaceTempView("custAccountsDFTbl")
        productMasterDF.createOrReplaceTempView("productMasterDFTbl")
        currencyQryDF.createOrReplaceTempView("currencyQryDFTbl")
        orderCapsDF.createOrReplaceTempView("orderCapsDFTbl")
        orderCapsGrpDF.createOrReplaceTempView("orderCapsGrpDFTbl")
        vendorSiteDF.createOrReplaceTempView("vendorSiteDFTbl")
        suppDF.createOrReplaceTempView("suppDFTbl")
        sourceLookupValuesDF.createOrReplaceTempView("sourceLookupDFTbl")
        coreCurrencyDF.createOrReplaceTempView("currencyDFTbl")

        println("Starting DB Table calls ")

        //ADGIT-9046
        var sval: SourceObject = null
        sval = getSourceInfo(dbObject, source, dateFormat)
        billRunFlag = sval.billRunFlag
        println("billRunFlag : " + billRunFlag)

        val currdf = sqlContext.sql("SELECT CURRENCY_CODE, PRECISION FROM currencyQryDFTbl")
        val cds = dataDF.rdd.map(r => r(0).toString() -> r(1).toString()).collect().toMap

        val sourcedf = sqlContext.sql("SELECT LOOKUP_CODE, MEANING FROM sourceLookupDFTbl")
        val sourceds = sourcedf.rdd.map(r => r(1).toString() -> r(0).toString()).collect().toMap

        println("Step 2 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis
        val reqdata = sqlContext.sql("SELECT COLUMN_NAME FROM deliveryImpColDFTbl where REQUIRED = 'Y' AND SOURCE_ID =" + source)
        val reqds = reqdata.rdd.map(req => req(0).toString()).collect()
        println("Columns from REQUIRED fields " + reqds.mkString(" "))

        var inputWOrderDF = sqlContext.sql("select * from inputTbl").drop("LINE_ID").drop("ORDER_ID").drop("ORG_ID").drop("TENANT_ID")
        inputWOrderDF.createOrReplaceTempView("inputWOrderDFTbl")

        var allInputDF11 = sqlContext.sql(" SELECT I.*, ola.ORDER_ID, ola.LINE_ID, ola.ORG_ID, ola.TENANT_ID, ola.INTENT from inputWOrderDFTbl I LEFT JOIN orderLinesTbl ola ON I." + ds.getOrElse("BILLING_CHANNEL_ID", "BILLING_CHANNEL_ID") + " = ola.BILLING_CHANNEL_ID")
        allInputDF11.createOrReplaceTempView("ainputDFTbl11")

        var allInputBuDF = sqlContext.sql("SELECT a.*, null AS PAY_BU_ID from ainputDFTbl11 a")
        if (ds.contains("PAY_BU_NAME")) {
          allInputBuDF = sqlContext.sql(" SELECT I.*,pbu.ORG_ID PAY_BU_ID from ainputDFTbl11 I LEFT JOIN businessUnitsDFTbl pbu ON trim(I." + ds.getOrElse("PAY_BU_NAME", "PAY_BU_NAME") + ") = pbu.NAME")
        }
        allInputBuDF.createOrReplaceTempView("ainputDFTbl1")

        var allInputSuppDF = sqlContext.sql("SELECT a.*, null AS SUPPLIER_ID from ainputDFTbl1 a")
        if (ds.contains("SUPPLIER")) {
          allInputSuppDF = sqlContext.sql(" SELECT I.*, s.SUPPLIER_ID from ainputDFTbl1 I LEFT JOIN suppDFTbl s ON I." + ds.getOrElse("SUPPLIER", null) + " = s.SUPPLIER_NAME AND " + ds.getOrElse("DELIVERY_DATE_FROM", null) + " between s.START_DATE AND s.END_DATE")
        }
        //allInputSuppDF.show(false)
        allInputSuppDF.createOrReplaceTempView("ainputDFTbl14")

        var allInputDF1 = sqlContext.sql("SELECT a.*, null AS SUPPLIER_SITE_ID from ainputDFTbl14 a")
        if (ds.contains("VENDOR_SITE_CODE")) {
          if (ds.contains("SUPPLIER")) {
            allInputDF1 = sqlContext.sql(" SELECT I.*, vs.SUPPLIER_SITE_ID, vs.START_DATE, vs.END_DATE, vs.STATUS, vs.SUPP_ORG_ID from ainputDFTbl14 I LEFT JOIN vendorSiteDFTbl vs ON I." + ds.getOrElse("VENDOR_SITE_CODE", "VENDOR_SITE_CODE") + " = vs.VENDOR_SITE_CODE AND " + ds.getOrElse("DELIVERY_DATE_FROM", null) + " between vs.START_DATE AND vs.END_DATE AND nvl(I.PAY_BU_ID,I.ORG_ID) = vs.SUPP_ORG_ID AND I.SUPPLIER_ID = vs.SUPPLIER_ID")
          } else {
            allInputDF1 = sqlContext.sql(" SELECT I.*, vs.SUPPLIER_SITE_ID, vs.START_DATE, vs.END_DATE, vs.STATUS, vs.SUPP_ORG_ID from ainputDFTbl14 I LEFT JOIN vendorSiteDFTbl vs ON I." + ds.getOrElse("VENDOR_SITE_CODE", "VENDOR_SITE_CODE") + " = vs.VENDOR_SITE_CODE AND " + ds.getOrElse("DELIVERY_DATE_FROM", null) + " between vs.START_DATE AND vs.END_DATE AND nvl(I.PAY_BU_ID,I.ORG_ID) = vs.SUPP_ORG_ID")
          }
        }
        allInputDF1.createOrReplaceTempView("ainputDFTbl12")

        /*var allInputDF1 = sqlContext.sql("SELECT a.*, null AS SUPPLIER_SITE_ID from ainputDFTbl11 a")
        if (ds.contains("VENDOR_SITE_CODE")) {
          allInputDF1 = sqlContext.sql(" SELECT I.*, vs.SUPPLIER_SITE_ID, vs.START_DATE, vs.END_DATE, vs.STATUS from ainputDFTbl11 I LEFT JOIN vendorSiteDFTbl vs ON I."+ds.getOrElse("VENDOR_SITE_CODE", "VENDOR_SITE_CODE")+" = vs.VENDOR_SITE_CODE AND "+ds.getOrElse("DELIVERY_DATE_FROM", null)+" between vs.START_DATE AND vs.END_DATE")
        }
        allInputDF1.createOrReplaceTempView("ainputDFTbl1")
        var allInputBuDF = sqlContext.sql("SELECT a.*, null AS PAY_BU_ID from ainputDFTbl1 a")
        if (ds.contains("PAY_BU_NAME")) {
          allInputBuDF = sqlContext.sql(" SELECT I.*,pbu.ORG_ID PAY_BU_ID from ainputDFTbl1 I LEFT JOIN businessUnitsDFTbl pbu ON trim(I." + ds.getOrElse("PAY_BU_NAME", "PAY_BU_NAME") + ") = pbu.NAME")
        }
        allInputBuDF.createOrReplaceTempView("ainputDFTbl12")*/

        var allInputCurrDF = sqlContext.sql("SELECT a.*, null AS PAY_CURRENCY_CODE from ainputDFTbl12 a")
        if (ds.contains("PAY_CURRENCY")) {
          allInputCurrDF = sqlContext.sql(" SELECT I.*,cur.CURRENCY_CODE PAY_CURRENCY_CODE from ainputDFTbl12 I LEFT JOIN currencyDFTbl cur ON trim(I." + ds.getOrElse("PAY_CURRENCY", "PAY_CURRENCY") + ") = cur.NAME")
        }
        allInputCurrDF = allInputCurrDF.repartition(2)
        broadcast(allInputCurrDF).createOrReplaceTempView("ainputDFTbl13")
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 2 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 3 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis
        var billChannelNullDF = sqlContext.sql("SELECT I.* from ainputDFTbl13 I where I.ORDER_ID is null or I." + ds.getOrElse("BILLING_CHANNEL_ID", "BILLING_CHANNEL_ID") + " is null")
        var allInputDF = sqlContext.sql("SELECT I.* from ainputDFTbl13 I INNER JOIN orderHeaderTbl oha ON I.ORDER_ID = oha.ORDER_ID")
        allInputDF = billChannelNullDF.unionByName(allInputDF,allowMissingColumns = true).repartition(2)
        allInputDF.createOrReplaceTempView("ainputDFTbl")

        var ainputDF = sqlContext.sql(" SELECT I.*, CURRENCY as ORDER_CURRENCY_CODE from ainputDFTbl I LEFT JOIN orderHeaderTbl oha ON I.ORDER_ID = oha.ORDER_ID")
        ainputDF.createOrReplaceTempView("allInputDFTbl")
        //ainputDF.show(false)

        println("before transformation ")
        var dtFormat = new SimpleDateFormat("MM/dd/yyyy")
        val now = Calendar.getInstance().getTime()
        var dt = dtFormat.format(now)
        val ds_last_key = ds.keys.toArray.last

        var ds_query_update = if (isBatch) "select IFACE_ID, " else "select "
        val ds_statquery = " ,LINE_ID AS LINE_ID,ORG_ID AS ORG_ID,TENANT_ID AS TENANT_ID,ORDER_ID AS ORDER_ID,SUPPLIER_SITE_ID AS SUPPLIER_SITE_ID,uniqueID as uniqueID,ORDER_CURRENCY_CODE as ORDER_CURRENCY_CODE,INTENT AS INTENT,PAY_BU_ID as PAY_BU_ID,PAY_CURRENCY_CODE as PAY_CURRENCY_CODE,SUPPLIER_ID AS SUPPLIER_ID"
        var ds_endquery = " from allInputDFTbl"
        for (key <- ds.keys) {
          if (key != ds_last_key) {
            ds_query_update = ds_query_update + ds(key) + " as " + key + ","
          } else {
            ds_query_update = ds_query_update + ds(key) + " as " + key
          }
        }

        ds_query_update = ds_query_update + ds_statquery + ds_endquery
        print("ds_query_update : " + ds_query_update)
        var ddf_dynamic = sqlContext.sql(ds_query_update)
        ddf_dynamic.cache()
        println("ddf_dynamic partitions : +ddf_dynamic.rdd.getNumPartitions+ ddf_dynamic records : " + ainputDF.count + " Time : " + Calendar.getInstance().getTime())
        ddf_dynamic.createOrReplaceTempView("initDataTbl")
        //ddf_dynamic.printSchema()
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 3 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 4 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis
        // transformation starts here
        val transdata = sqlContext.sql("SELECT COLUMN_NAME,TRANSFORMATION FROM deliveryImpColDFTbl  where IMPORT_ENABLE = 'Y' AND SOURCE_ID =" + source)
        val transds = transdata.rdd.map(r => r(0).toString() -> r(1).toString()).collect().toMap;

        val last_key = transds.keys.toArray.last
        var query_update = "select "
        val statquery = " ,LINE_ID AS LINE_ID,ORG_ID AS ORG_ID,TENANT_ID AS TENANT_ID,ORDER_ID AS ORDER_ID,SUPPLIER_SITE_ID AS SUPPLIER_SITE_ID, uniqueID as uniqueID,ORDER_CURRENCY_CODE as ORDER_CURRENCY_CODE,INTENT AS INTENT,PAY_BU_ID as PAY_BU_ID,PAY_CURRENCY_CODE as PAY_CURRENCY_CODE,SUPPLIER_ID AS SUPPLIER_ID"
        var endquery = " from initDataTbl"
        for (key <- transds.keys) {
          if (key != last_key) {
            query_update = query_update + transds(key) + " as " + key + ","
          } else {
            query_update = query_update + transds(key) + " as " + key
          }
        }

        query_update = query_update + statquery + endquery
        //  print(query_update)
        val transddf = sqlContext.sql(query_update)
        transddf.createOrReplaceTempView("initDFTbl")

        var deliveryDF = sqlContext.sql("select * from initDFTbl")
        var custAccQuery: String =
          """SELECT site.ORIG_SYSTEM_REFERENCE_VALUE AS SELLTO_SITE_ORIG_SYS_REF, site.SITE_NUMBER AS SELLTO_SITE_NUMBER,
                          cust.ACCOUNT_NUMBER AS SELLTO_CUSTOMER_NUMBER, cust.ORIG_SYSTEM_REFERENCE_VALUE AS SELLTO_CUST_ORIG_SYS_REF
                          FROM custAccountsSitesDFTbl site INNER JOIN custAccountsDFTbl cust
                          ON site.CUST_ACCOUNT_ID = cust.CUST_ACCOUNT_ID"""
        var custAccdf = sqlContext.sql(custAccQuery).repartition(2)
        custAccdf.createOrReplaceTempView("custAccdfTbl")

        if (colds.contains("SELL_TO_SITE_ORIG_SYS_REF") || colds.contains("SELL_TO_SITE_NUMBER")
          || colds.contains("SELL_TO_CUST_ORIG_SYS_REF") || colds.contains("SELL_TO_CUSTOMER_NUMBER")) {
          var deliveryCustDF = sqlContext.sql("select * from initDFTbl").repartition(2)
          var query: String = ""
          if (colds.contains("SELL_TO_SITE_NUMBER")) {
            query =
              """SELECT I.*, site.SELLTO_SITE_ORIG_SYS_REF AS SELLTO_SITE_ORIG_SYS_REF, site.SELLTO_SITE_NUMBER AS SELLTO_SITE_NUMBER,
                    site.SELLTO_CUSTOMER_NUMBER AS SELLTO_CUSTOMER_NUMBER, site.SELLTO_CUST_ORIG_SYS_REF AS SELLTO_CUST_ORIG_SYS_REF
                    FROM initDFTbl I left join custAccdfTbl site on I.SELL_TO_SITE_NUMBER = site.SELLTO_SITE_NUMBER"""
          } else if (colds.contains("SELL_TO_SITE_ORIG_SYS_REF")) {
            query =
              """SELECT I.*, site.SELLTO_SITE_ORIG_SYS_REF AS SELLTO_SITE_ORIG_SYS_REF, site.SELLTO_SITE_NUMBER AS SELLTO_SITE_NUMBER,
                    site.SELLTO_CUSTOMER_NUMBER AS SELLTO_CUSTOMER_NUMBER, site.SELLTO_CUST_ORIG_SYS_REF AS SELLTO_CUST_ORIG_SYS_REF
                    FROM initDFTbl I LEFT JOIN custAccdfTbl site ON I.SELL_TO_SITE_ORIG_SYS_REF = site.ORIG_SYSTEM_REFERENCE"""
          } else if (colds.contains("SELL_TO_CUSTOMER_NUMBER")) {
            query =
              """SELECT I.*, null AS SELLTO_SITE_ORIG_SYS_REF, null AS SELLTO_SITE_NUMBER,
                    site.ACCOUNT_NUMBER AS SELLTO_CUSTOMER_NUMBER, site.ORIG_SYSTEM_REFERENCE AS SELLTO_CUST_ORIG_SYS_REF
                    FROM initDFTbl I LEFT JOIN custAccountsDFTbl site ON I.SELL_TO_CUSTOMER_NUMBER = site.ACCOUNT_NUMBER"""
          } else if (colds.contains("SELL_TO_CUST_ORIG_SYS_REF")) {
            query =
              """SELECT I.*, null AS SELLTO_SITE_ORIG_SYS_REF, null AS SELLTO_SITE_NUMBER,
                    site.ACCOUNT_NUMBER AS SELLTO_CUSTOMER_NUMBER, site.ORIG_SYSTEM_REFERENCE AS SELLTO_CUST_ORIG_SYS_REF
                    FROM initDFTbl I LEFT JOIN custAccountsDFTbl site ON I.SELL_TO_CUST_ORIG_SYS_REF = site.ORIG_SYSTEM_REFERENCE"""
          }

          deliveryCustDF = sqlContext.sql(query).repartition(2)
          deliveryCustDF.createOrReplaceTempView("deliveryCustDFTbl")

          var deliveryCustDF1 = sqlContext.sql("select * from initDFTbl").drop("SELL_TO_SITE_ORIG_SYS_REF").drop("SELL_TO_SITE_NUMBER").drop("SELL_TO_CUSTOMER_NUMBER").drop("SELL_TO_CUST_ORIG_SYS_REF")
          deliveryCustDF1.createOrReplaceTempView("deliveryCustDF1Tbl")

          query =
            """SELECT I.*, b.SELLTO_SITE_ORIG_SYS_REF AS SELL_TO_SITE_ORIG_SYS_REF, b.SELLTO_SITE_NUMBER AS SELL_TO_SITE_NUMBER,
                      b.SELLTO_CUSTOMER_NUMBER AS SELL_TO_CUSTOMER_NUMBER, b.SELLTO_CUST_ORIG_SYS_REF AS SELL_TO_CUST_ORIG_SYS_REF
                      FROM deliveryCustDF1Tbl I LEFT JOIN deliveryCustDFTbl b ON I.uniqueID = b.uniqueID """

          deliveryDF = sqlContext.sql(query).repartition(2)
        }

        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 4 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 5 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis

        deliveryDF = deliveryDF.withColumn("PRICE_OVERRIDE", lit(null))
          .withColumn("COST_OVERRIDE", lit(null))
          .withColumn("PRICED_DATE", lit(null))
          .withColumn("COSTED_DATE", lit(null))
          .withColumn("USER_PRICED_FLAG", lit("N"))
          .withColumn("USER_COSTED_FLAG", lit("N"))

        if (transds.keys.contains("PRICE")) {
          deliveryDF = deliveryDF.withColumn("USER_PRICED_FLAG", when($"PRICE".isNotNull, lit("Y")).otherwise(lit("N")))
        } else {
          deliveryDF = deliveryDF.withColumn("PRICE", lit(null))
        }

        if (transds.keys.contains("COST")) {
          deliveryDF = deliveryDF.withColumn("USER_COSTED_FLAG", when($"COST".isNotNull, lit("Y")).otherwise(lit("N")))
        } else {
          deliveryDF = deliveryDF.withColumn("COST", lit(null))
        }

        if (transds.keys.contains("BILL_AMOUNT")) {
          deliveryDF = deliveryDF.withColumn("PRICE", when($"BILL_AMOUNT" === 0 && $"DELIVERED_QUANTITY" === 0 && $"PRICE".isNull, lit(0))
            .when($"BILL_AMOUNT".isNotNull && $"PRICE".isNull, $"BILL_AMOUNT" / $"DELIVERED_QUANTITY")
            .otherwise($"PRICE")
          )
            .withColumn("PRICE_OVERRIDE", when($"BILL_AMOUNT".isNotNull && ($"PRICE" * $"DELIVERED_QUANTITY") === $"BILL_AMOUNT", lit("Y")))
            .withColumn("PRICED_QUANTITY", when($"BILL_AMOUNT".isNotNull && $"PRICE".isNotNull && $"DELIVERED_QUANTITY".isNotNull, $"DELIVERED_QUANTITY"))
            .withColumn("PRICED_DATE", when($"BILL_AMOUNT".isNotNull && $"PRICE".isNotNull && $"DELIVERED_QUANTITY".isNotNull, lit(current_date().cast(StringType))))
        }
        if (transds.keys.contains("PAYABLE_AMT")) {
          deliveryDF = deliveryDF.withColumn("COST", when($"PAYABLE_AMT" === 0 && $"DELIVERED_QUANTITY" === 0 && $"COST".isNull, lit(0))
            .when($"PAYABLE_AMT".isNotNull && $"COST".isNull, $"PAYABLE_AMT" / $"DELIVERED_QUANTITY")
            .otherwise($"COST")
          )
            .withColumn("COST_OVERRIDE", when($"PAYABLE_AMT".isNotNull && ($"COST" * $"DELIVERED_QUANTITY") === $"PAYABLE_AMT", lit("Y")))
            .withColumn("COSTED_DATE", when($"PAYABLE_AMT".isNotNull && $"COST".isNotNull && $"DELIVERED_QUANTITY".isNotNull, lit(current_date().cast(StringType))))
        }

        var hierConfDF, hierMasDF: DataFrame = null
        var hierMap: Map[String, String] = Map()
        if (transds.keys.contains("HIERARCHY_ATTRIBUTE1") || transds.keys.contains("HIERARCHY_ATTRIBUTE2") ||
          transds.keys.contains("HIERARCHY_ATTRIBUTE3") || transds.keys.contains("HIERARCHY_ATTRIBUTE4") ||
          transds.keys.contains("HIERARCHY_ATTRIBUTE5")) {
          println("Getting Hierarchy Data " + Calendar.getInstance().getTime())
          //HierConf
          val hierConfQry = s"""(select distinct HIERARCHY_ATTR_COL, to_char(CONTEXT_ID) CONTEXT_ID from ADORB.HIERARCHY_CONFIG where HIERARCHY_SCOPE = 'Deliveries') hier_conf_query"""
          hierConfDF = spark.read.jdbc(dbHost, hierConfQry, conn.value)
          //hierConfDF.show(false)
          //HierConfMap
          hierMap = hierConfDF.map(r => r.getString(0) -> r.getString(1)).collect().toMap
          //println("HierMap: " + hierMap)

          //HierMaster
          val hierMasQry = s"""(select to_char(CONTEXT_ID) CONTEXT_ID, HIERARCHY_VALUE_CODE, HIERARCHY_SEG_COMBINE from hierarchy_master) hier_mas_query"""
          hierMasDF = spark.read.jdbc(dbHost, hierMasQry, conn.value)
          //hierMasDF.show(false)
        }

        for (x <- 1 to 5) {
          if (transds.keys.contains(s"HIERARCHY_ATTRIBUTE$x")) {
            println(s"Getting Segment Value for Hier Attr $x: " + Calendar.getInstance().getTime())
            deliveryDF = deliveryDF.withColumn(s"Hier${x}ContextID", lit(hierMap.getOrElse(s"HIERARCHY_ATTRIBUTE$x", null))).alias("d1")
              .join(hierMasDF.alias("d2"), $"d1.Hier${x}ContextID" === $"d2.CONTEXT_ID" &&
                $"d1.HIERARCHY_ATTRIBUTE$x" === $"d2.HIERARCHY_VALUE_CODE", "left")
              .select($"d1.*", $"d2.HIERARCHY_SEG_COMBINE".alias(s"HIERARCHY_ATTRIBUTE${x}_V"))
          }
        }

        deliveryDF.repartition(8).createOrReplaceTempView("tableDFTbl")
        deliveryDF.cache()
        println("FinaldeliveryDF: ")
        deliveryDF.show(false)
        //println("deliveryDF partitions : +deliveryDF.rdd.getNumPartitions+ deliveryDF records : " + deliveryDF.count + " Time : " + Calendar.getInstance().getTime())

        var iErrorDF = sqlContext.sql("SELECT * from tableDFTbl where " + reqds(0) + " IS NULL or  " + reqds(0) + "  = \"\"")
          .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-REQD-1000", null)), lit(":MAND_COL"), lit(ds.getOrElse(reqds(0), null))))
        //var ln: Int = reqds.length - 1
        for (l <- 1 to reqds.length - 1) {
          var errDF = sqlContext.sql("SELECT * from tableDFTbl where " + reqds(l) + " IS NULL or  " + reqds(l) + "  = \"\"")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-REQD-1000", null)), lit(":MAND_COL"), lit(ds.getOrElse(reqds(l), null))))
          iErrorDF = errDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        println(" done checking for required fields ")

        if (!isBatch) {
          val numericDf = sqlContext.sql("SELECT COLUMN_NAME FROM deliveryImpColDFTbl where COLUMN_TYPE = 'NUMBER' AND OPTIONAL <> 'Y' AND IMPORT_ENABLE = 'Y' AND SOURCE_ID =" + source)
          val numds = numericDf.rdd.map(req1 => req1(0).toString()).collect()
          println("numds : " + numds)
          //var nln: Int = numds.length - 1
          for (l <- 0 to numds.length - 1) {
            var eDf = deliveryDF.filter(!validateLongDf(_, numds(l)))
              .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-NUM-1018", null)), lit(":NUM_COL"), lit(ds.getOrElse(numds(l), null))))
            iErrorDF = eDf.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          }
        }

        if (transds.keys.contains("BILL_AMOUNT")) {
          var errBillDF = deliveryDF.filter("BILL_AMOUNT is not null and round(BILL_AMOUNT, 2) != round((DELIVERED_QUANTITY * PRICE), 2)")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-BAMT-1001", null)))
          var errBillQtyDF = deliveryDF.filter("BILL_AMOUNT is not null and BILL_AMOUNT != 0  and DELIVERED_QUANTITY = 0")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-ZQTY-BA-1002", null)))
          iErrorDF = iErrorDF.unionByName(errBillDF,allowMissingColumns = true).unionByName(errBillQtyDF,allowMissingColumns = true).repartition(2)
        }

        if (transds.keys.contains("PAYABLE_AMT")) {
          var errPayDF = deliveryDF.filter("PAYABLE_AMT is not null and round(PAYABLE_AMT, 2) != round((DELIVERED_QUANTITY * COST), 2)").withColumn("Error_Message", lit(errMap.getOrElse("DI-PAMT-1003", null)))
          var errPayQtyDF = deliveryDF.filter("PAYABLE_AMT is not null and PAYABLE_AMT != 0  and DELIVERED_QUANTITY = 0").withColumn("Error_Message", lit(errMap.getOrElse("DI-ZQTY-PA-1004", null)))
          iErrorDF = iErrorDF.unionByName(errPayDF,allowMissingColumns = true).unionByName(errPayQtyDF,allowMissingColumns = true).repartition(2)
        }

        for (x <- 1 to 5) {
          if (transds.keys.contains(s"HIERARCHY_ATTRIBUTE$x")) {
            println(s"Hier Attr $x Validation" + Calendar.getInstance().getTime())
            val hierErrDF = deliveryDF.filter($"Hier${x}ContextID".isNull)
              .withColumn("Error_Message",
                regexp_replace(lit(errMap.getOrElse("DI-HIER-NE-1019", null)), lit(":HIER_ATTR"), lit(ds.getOrElse(s"HIERARCHY_ATTRIBUTE$x", null))))

            val hierErrDF1 = deliveryDF.filter($"HIERARCHY_ATTRIBUTE$x".isNotNull && $"HIERARCHY_ATTRIBUTE${x}_V".isNull)
              .withColumn("Error_Message",
                regexp_replace(lit(errMap.getOrElse("DI-HIER-1020", null)), lit(":HIER_ATTR"), lit(ds.getOrElse(s"HIERARCHY_ATTRIBUTE$x", null))))
            iErrorDF = iErrorDF.unionByName(hierErrDF,allowMissingColumns = true).unionByName(hierErrDF1,allowMissingColumns = true).repartition(2)
          }
        }

        if (!isBatch) {
          println("Step 7 " + Calendar.getInstance().getTime())
          val dtDf = sqlContext.sql("SELECT COLUMN_NAME FROM deliveryImpColDFTbl where COLUMN_TYPE = 'DATE' AND OPTIONAL <> 'Y' AND IMPORT_ENABLE = 'Y' AND SOURCE_ID =" + source)
          val dtds = dtDf.rdd.map(req1 => req1(0).toString()).collect()

          var dln: Int = dtds.length - 1
          for (l <- 0 to dtds.length - 1) {
            var eDf = deliveryDF.filter(!validateDf(_, dtds(l), dateFormat))
              .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-DFMT-1005", null)), lit(":DATE_COL"), lit(ds.getOrElse(dtds(l), null))))
            iErrorDF = eDf.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          }
        }

        if (colds.contains("SELL_TO_SITE_NUMBER")) {
          var siteRefDF = sqlContext.sql(" SELECT a.* from tableDFTbl a LEFT JOIN custAccountsSitesDFTbl b ON a.SELL_TO_SITE_NUMBER = b.SITE_NUMBER where b.SITE_NUMBER is NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("SELL_TO_SITE_NUMBER", null))))
          iErrorDF = siteRefDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        println(" done checking valid data " + Calendar.getInstance().getTime())
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 5 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 6 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis
        var dupsQry1: String =
          """SELECT DELIVERY_REFERENCE,LINE_ID, ORDER_ID, ORG_ID, TENANT_ID from (SELECT DELIVERY_REFERENCE, DELIVERY_DATE_FROM, DELIVERY_DATE_TO,
                              LINE_ID, ORDER_ID, ORG_ID, TENANT_ID, count(1) as cnt from tableDFTbl where DELIVERY_REFERENCE IS NOT NULL
                              group by DELIVERY_REFERENCE, DELIVERY_DATE_FROM, DELIVERY_DATE_TO, LINE_ID, ORDER_ID, ORG_ID, TENANT_ID) where cnt > 1""";

        var dupsDF1 = sqlContext.sql(dupsQry1).repartition(2)
        dupsDF1.createOrReplaceTempView("dupsTbl1")

        var dupsQry3: String =
          """SELECT I.* from tableDFTbl I INNER JOIN dupsTbl1 DP ON I.DELIVERY_REFERENCE IS NOT NULL AND I.LINE_ID = DP.LINE_ID AND I.ORDER_ID = DP.ORDER_ID
                           AND I.ORG_ID = DP.ORG_ID AND I.TENANT_ID = DP.TENANT_ID AND I.DELIVERY_REFERENCE IS NOT NULL AND I.DELIVERY_REFERENCE = DP.DELIVERY_REFERENCE""";
        var idupsDF3 = sqlContext.sql(dupsQry3)
          .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-DREF-1007", null)), lit(":DEL_REF"),
            lit(ds.getOrElse("DELIVERY_REFERENCE", null))))
          .repartition(2)
        iErrorDF = idupsDF3.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)

        if (transds.keys.contains("SOURCE")) {
          var dupsQry2: String =
            """SELECT SOURCE, DELIVERY_DATE_FROM, DELIVERY_DATE_TO,LINE_ID, ORDER_ID, ORG_ID, TENANT_ID from (SELECT SOURCE, DELIVERY_DATE_FROM,
                        DELIVERY_DATE_TO, LINE_ID, ORDER_ID, ORG_ID, TENANT_ID, count(1) as cnt from tableDFTbl where DELIVERY_REFERENCE IS NULL
                        group by SOURCE, DELIVERY_DATE_FROM, DELIVERY_DATE_TO,LINE_ID, ORDER_ID, ORG_ID, TENANT_ID) where cnt > 1""";

          var dupsDF2 = sqlContext.sql(dupsQry2).repartition(2)
          dupsDF2.createOrReplaceTempView("dupsTbl2")

          var dupsQry4: String =
            """SELECT I.* from tableDFTbl I INNER JOIN dupsTbl2 DP ON I.DELIVERY_REFERENCE IS NULL AND I.LINE_ID = DP.LINE_ID AND I.ORDER_ID = DP.ORDER_ID
                           AND I.ORG_ID = DP.ORG_ID AND I.TENANT_ID = DP.TENANT_ID
                           AND I.DELIVERY_REFERENCE IS NULL AND NVL(DP.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DP.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DP.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var idupsDF4 = sqlContext.sql(dupsQry4).repartition(2)
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-DUPS-1007", null)));          iErrorDF = idupsDF4.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        } else {
          var dupsQry2: String = """SELECT DELIVERY_DATE_FROM, DELIVERY_DATE_TO,LINE_ID, ORDER_ID, ORG_ID, TENANT_ID from (SELECT DELIVERY_DATE_FROM,DELIVERY_DATE_TO, LINE_ID, ORDER_ID, ORG_ID, TENANT_ID, count(1) as cnt from tableDFTbl where DELIVERY_REFERENCE IS NULL group by DELIVERY_DATE_FROM, DELIVERY_DATE_TO,LINE_ID, ORDER_ID, ORG_ID, TENANT_ID) where cnt > 1""";

          var dupsDF2 = sqlContext.sql(dupsQry2).repartition(2)
          dupsDF2.createOrReplaceTempView("dupsTbl2")

          var dupsQry4: String = """SELECT I.* from tableDFTbl I INNER JOIN dupsTbl2 DP ON I.DELIVERY_REFERENCE IS NULL AND I.LINE_ID = DP.LINE_ID AND I.ORDER_ID = DP.ORDER_ID  AND I.ORG_ID = DP.ORG_ID AND I.TENANT_ID = DP.TENANT_ID AND I.DELIVERY_REFERENCE IS NULL AND to_date(DP.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DP.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var idupsDF4 = sqlContext.sql(dupsQry4)
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-DUPS-1007", null)))

          iErrorDF = idupsDF4.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        println(" done checking dups " + Calendar.getInstance().getTime())

        if (transds.keys.contains("FIN_APP_ORG_ID")) {
          var ibusinessUnitsDF = sqlContext.sql(" SELECT I.* from (select * from tableDFTbl where (FIN_APP_ORG_ID IS NOT NULL AND FIN_APP_ORG_ID != \"\")) I LEFT JOIN businessUnitsDFTbl B ON I.FIN_APP_ORG_ID = B.org_id WHERE B.org_id IS NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("FIN_APP_ORG_ID", null))))
          iErrorDF = ibusinessUnitsDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        if (transds.keys.contains("LEGAL_ENTITY_ID")) {
          var ilegalEntityDF = sqlContext.sql(" SELECT I.* from (Select * from tableDFTbl where (legal_entity_id IS NOT NULL AND legal_entity_id != \"\")) I LEFT JOIN legalEntityDFTbl le ON I.legal_entity_id = le.legal_entity_id where le.legal_entity_id IS NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("LEGAL_ENTITY_ID", null))))
          iErrorDF = ilegalEntityDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        if (transds.keys.contains("CURRENCY_CODE")) {
          val temp_df = spark.sql("select * from tableDFTbl")

          var icoreCurrenciesDF = temp_df.join(coreCurrenciesDF.select("currency_cd"), $"CURRENCY_CODE" === $"currency_cd", "left").filter($"currency_cd".isNull && $"CURRENCY_CODE".isNotNull).drop("currency_cd")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("CURRENCY_CODE", null))))
          iErrorDF = icoreCurrenciesDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 6 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 7 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis

        if (transds.keys.contains("UOM_CODE")) {

          val temp_df = spark.sql("select * from tableDFTbl")
          var icoreLookupValuesDF = temp_df.join(coreLookupValuesDF.select("LOOKUP_CODE"), $"UOM_CODE" === $"LOOKUP_CODE", "left").filter($"LOOKUP_CODE".isNull && $"UOM_CODE".isNotNull).drop("LOOKUP_CODE")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("UOM_CODE", null))))
          iErrorDF = icoreLookupValuesDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          //println("icoreLookupValuesDF partitions : "+iErrorDF.rdd.getNumPartitions+" icoreLookupValuesDF records : "+iErrorDF.count+" Time : "+Calendar.getInstance().getTime())
        }

        if (transds.keys.contains("COMPONENT")) {
          val temp_df = spark.sql("select * from tableDFTbl")
          println("temp_df Component")
          temp_df.show(false)
          var ipmasterDF = temp_df.join(productMasterDF.select("ITEM_NAME", "PROD_ORG_ID"), $"COMPONENT" === $"ITEM_NAME", "left").filter($"ITEM_NAME".isNull && $"COMPONENT".isNotNull).drop("ITEM_NAME")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("COMPONENT", null))))
          ipmasterDF.show(false)
          var ipmasterDF1 = spark.emptyDataFrame
          if (transds.keys.contains("FIN_APP_ORG_ID")) {
            ipmasterDF1 = temp_df.join(productMasterDF.select("ITEM_NAME", "PROD_ORG_ID"), $"COMPONENT" === $"ITEM_NAME", "left")
              .withColumn("Error_Message", when(
                col("COMPONENT").isNotNull && col("PROD_ORG_ID").isNotNull &&
                  ((col("FIN_APP_ORG_ID").isNotNull && col("PROD_ORG_ID").notEqual(col("FIN_APP_ORG_ID"))) || (col("PROD_ORG_ID").notEqual(col("ORG_ID"))))
                , concat(lit("BU on Component Not matching either with FIN_APP_ORG_ID or BU at Order Header. |"), lit(ds.getOrElse("COMPONENT", null)))).otherwise(lit(null)))
              .drop("ITEM_NAME", "PROD_ORG_ID")
          }
          else {
            ipmasterDF1 = temp_df.join(productMasterDF.select("ITEM_NAME", "PROD_ORG_ID"), $"COMPONENT" === $"ITEM_NAME", "left")
              .withColumn("Error_Message", when(
                col("COMPONENT").isNotNull && col("PROD_ORG_ID").isNotNull &&
                  (col("PROD_ORG_ID").notEqual(col("ORG_ID")))
                , concat(lit("BU on Component Not matching either with FIN_APP_ORG_ID or BU at Order Header. |"), lit(ds.getOrElse("COMPONENT", null)))).otherwise(lit(null)))
              .drop("ITEM_NAME", "PROD_ORG_ID")
          }

          println("ipmasterDF1")
          ipmasterDF1.show(false)
          iErrorDF.show(false)
          //          System.exit(0)
          iErrorDF = ipmasterDF1.filter($"Error_Message".isNotNull).unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          //println("ipmasterDF partitions : "+iErrorDF.rdd.getNumPartitions+" ipmasterDF records : "+iErrorDF.count+" Time : "+Calendar.getInstance().getTime())
        }

        if (colds.contains("SELL_TO_SITE_NUMBER")) {
          val temp_df = spark.sql("select * from tableDFTbl")
          var icustAccountsSitesDF = temp_df.join(custAccountsSitesDF.select("SITE_NUMBER"), $"SELL_TO_SITE_NUMBER" === $"SITE_NUMBER", "left").filter($"SITE_NUMBER".isNull && $"SELL_TO_SITE_NUMBER".isNotNull).drop("SITE_NUMBER")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("SELL_TO_SITE_NUMBER", null))))
          iErrorDF = icustAccountsSitesDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          //println("icustAccountsSitesDF partitions : "+iErrorDF.rdd.getNumPartitions+" icustAccountsSitesDF records : "+iErrorDF.count+" Time : "+Calendar.getInstance().getTime())
        }

        if (transds.keys.contains("DELIVERY_TYPE")) {
          var iDeliveryDtDF = sqlContext.sql("SELECT I.* from tableDFTbl I where I.DELIVERY_TYPE <> 'LEGACY' and I.DELIVERY_DATE_FROM <> \"\" and I.DELIVERY_DATE_TO <> \"\" and nvl(I.DELIVERY_DATE_FROM,'-1') <> '-1' and nvl(I.DELIVERY_DATE_TO,'-1') <> '-1'  and SUBSTR(I.DELIVERY_DATE_FROM,0, 2) != SUBSTR(I.DELIVERY_DATE_TO,0, 2)")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-DATE-1008", null)), lit(":DATEFROM"),
              lit(ds.getOrElse("DELIVERY_DATE_FROM", null))))
            .withColumn("Error_Message", regexp_replace($"Error_Message", lit(":DATETO"),
              lit(ds.getOrElse("DELIVERY_DATE_TO", null))))
          iErrorDF = iDeliveryDtDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          //println("iDeliveryDtDF partitions : "+iErrorDF.rdd.getNumPartitions+" iDeliveryDtDF records : "+iErrorDF.count+" Time : "+Calendar.getInstance().getTime())
        }

        if (transds.keys.contains("SOURCE")) {
          /* var sourceLookupDF = sqlContext.sql(" SELECT I.* from (Select * from tableDFTbl where (SOURCE IS NOT NULL AND SOURCE != \"\")) I LEFT JOIN sourceLookupDFTbl le ON I.source = le.meaning where le.meaning IS NULL")
           .withColumn("Error_Message", lit(ds.getOrElse("SOURCE", null) + " is not valid"))*/
          val temp_df = spark.sql("select * from tableDFTbl")

          var sourceLookupDF = temp_df.join(sourceLookupValuesDF.select("meaning"), $"SOURCE" === $"meaning", "left").filter($"meaning".isNull && $"SOURCE".isNotNull).drop("meaning")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("SOURCE", null))))
          iErrorDF = sourceLookupDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("sourceLookupDF partitions : +iErrorDF.rdd.getNumPartitions+ sourceLookupDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())
        }

        if (transds.keys.contains("COST_LINE_TYPE")) {
          val temp_df = spark.sql("select * from tableDFTbl")
          var costLineDF = temp_df.join(costLineTypeDF.select("COST_LINE_TYPE_MEANING"), $"COST_LINE_TYPE" === $"COST_LINE_TYPE_MEANING", "left")
            .filter($"COST_LINE_TYPE_MEANING".isNull && $"COST_LINE_TYPE".isNotNull).drop("COST_LINE_TYPE_MEANING")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("COST_LINE_TYPE", null))))
          iErrorDF = costLineDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("costLineTypeDF partitions : +iErrorDF.rdd.getNumPartitions+ costLineTypeDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())
          val temp_df_1 = temp_df.withColumn("Error_Message",
            when(lit(costMgtFlag) === lit("No") && col("COST_LINE_TYPE").equalTo("Accruals"),
           regexp_replace(lit(errMap.getOrElse("DI-REV-COST-1011", null)),lit(":COL"),
            lit(ds.getOrElse("COST_LINE_TYPE", null)))))
            .filter($"Error_Message".isNotNull)
          iErrorDF = temp_df_1.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("costLineTypeDF partitions : +iErrorDF.rdd.getNumPartitions+ costLineTypeDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())

        }

        if (transds.keys.contains("REVENUE_LINE_TYPE")) {
          val temp_df = spark.sql("select * from tableDFTbl")
          var revenueLineDF = temp_df.join(revLineTypeDF.select("REVENUE_LINE_TYPE_MEANING"), $"REVENUE_LINE_TYPE" === $"REVENUE_LINE_TYPE_MEANING", "left")
            .filter($"REVENUE_LINE_TYPE_MEANING".isNull && $"REVENUE_LINE_TYPE".isNotNull).drop("REVENUE_LINE_TYPE_MEANING")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("REVENUE_LINE_TYPE", null))))
          iErrorDF = revenueLineDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("revenueLineTypeDF partitions : +iErrorDF.rdd.getNumPartitions+ RevLineTypeDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())
          val rev_temp_df = temp_df.withColumn("Error_Message",
            when(lit(revAccrFlag) === lit("N") && col("REVENUE_LINE_TYPE").equalTo("Accruals"),
              regexp_replace(lit(errMap.getOrElse("DI-REV-ACC-1012", null)), lit(":COL"),
                lit(ds.getOrElse("REVENUE_LINE_TYPE", null)))))
            .filter($"Error_Message".isNotNull)
          iErrorDF = rev_temp_df.unionByName(iErrorDF, allowMissingColumns = true).repartition(2)
          println("revenueLineTypeDF partitions : +iErrorDF.rdd.getNumPartitions+ revLineTypeDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())

        }

        if (transds.keys.contains("PAYMENT_STATUS")) {
          val temp_df = spark.sql("select * from tableDFTbl")

          var costStsDF = temp_df.join(costStatusDF.select("meaning"), $"PAYMENT_STATUS" === $"meaning", "left").filter($"meaning".isNull && $"PAYMENT_STATUS".isNotNull).drop("meaning")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("PAYMENT_STATUS", null))))
          iErrorDF = costStsDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("costStatusDF partitions : +iErrorDF.rdd.getNumPartitions+ costStatusDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())
        }

        if (transds.keys.contains("COST_COMPONENT_NAME")) {
          val temp_df = spark.sql("select * from tableDFTbl")

          var costCompDF = temp_df.join(costComponentsDF.select("COST_COMP_NAME"), $"COST_COMPONENT_NAME" === $"COST_COMP_NAME", "left").filter($"COST_COMP_NAME".isNull && $"COST_COMPONENT_NAME".isNotNull).drop("COST_COMP_NAME")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("COST_COMPONENT_NAME", null))))
          iErrorDF = costCompDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          println("costCompDF partitions : +iErrorDF.rdd.getNumPartitions+ costCompDF records : " + iErrorDF.count + " Time : " + Calendar.getInstance().getTime())
        }

        var orderLineDF1 = orderLineDF.select("BILLING_CHANNEL_ID", "EFFECTIVE_START_DATE")
        var eOrderLineDF = deliveryDF.alias("d1").join(orderLineDF1.alias("d2"), $"d1.BILLING_CHANNEL_ID" === $"d2.BILLING_CHANNEL_ID", "left_outer")
          .filter(col("EFFECTIVE_START_DATE").isNull)
          .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-BCHN-1009", null)), lit(":BILL_CHANNEL_ID"),
            lit(ds.getOrElse("BILLING_CHANNEL_ID", null))))
          .drop("EFFECTIVE_START_DATE")
          .select($"d1.*", $"Error_Message")
        iErrorDF = eOrderLineDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)


		var orderLineDF_1 = orderLineDF.select("BILLING_CHANNEL_ID","BILLING_FREQUENCY")

		var eOrderLineDF1 = deliveryDF.alias("d1").join(orderLineDF_1.alias("d2"),$"d1.BILLING_CHANNEL_ID" === $"d2.BILLING_CHANNEL_ID","left_outer")
          .filter(col("BILLING_FREQUENCY") === ("DAILY") &&
             to_date(col("DELIVERY_DATE_FROM"), "yyyy-MM-dd").cast("timestamp") =!= to_date(col("DELIVERY_DATE_TO"), "yyyy-MM-dd").cast("timestamp"))
          .withColumn("Error_Message",lit(errMap.getOrElse("DI-DDF-1010", null)))
          .drop("BILLING_FREQUENCY")
          .select($"d1.*", $"Error_Message")
        iErrorDF = eOrderLineDF1.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)

        var orderLineDF2 = orderLineDF.select("EFFECTIVE_START_DATE", "EFFECTIVE_END_DATE", "BILLING_CHANNEL_ID")
        var idateDf = deliveryDF.alias("d1").join(orderLineDF2.alias("d2"), $"d1.BILLING_CHANNEL_ID" === $"d2.BILLING_CHANNEL_ID", "left_outer")
          .filter(to_date(unix_timestamp(col("DELIVERY_DATE_FROM"), "yyyy-MM-dd").cast("timestamp")) < to_date(unix_timestamp(col("EFFECTIVE_START_DATE"), "yyyy-MM-dd").cast("timestamp"))
            or to_date(unix_timestamp(col("DELIVERY_DATE_FROM"), "yyyy-MM-dd").cast("timestamp")) > to_date(unix_timestamp(col("EFFECTIVE_END_DATE"), "yyyy-MM-dd").cast("timestamp"))
            or to_date(unix_timestamp(col("DELIVERY_DATE_TO"), "yyyy-MM-dd").cast("timestamp")) < to_date(unix_timestamp(col("EFFECTIVE_START_DATE"), "yyyy-MM-dd").cast("timestamp"))
            or to_date(unix_timestamp(col("DELIVERY_DATE_TO"), "yyyy-MM-dd").cast("timestamp")) > to_date(unix_timestamp(col("EFFECTIVE_END_DATE"), "yyyy-MM-dd").cast("timestamp")))
          .withColumn("Error_Message", lit(errMap.getOrElse("DI-OLDT-1010", null)))
          .drop("EFFECTIVE_START_DATE").drop("EFFECTIVE_END_DATE")
          .select($"d1.*", $"Error_Message")
        iErrorDF = idateDf.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)

        if (transds.keys.contains("SUPPLIER")) {
          var eSupplierDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where a.SUPPLIER IS NOT NULL) I LEFT JOIN suppDFTbl s ON I.SUPPLIER = s.SUPPLIER_NAME AND I.DELIVERY_DATE_FROM between s.START_DATE AND s.END_DATE where s.SUPPLIER_NAME IS NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("SUPPLIER", null))))
          iErrorDF = eSupplierDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        if (transds.keys.contains("VENDOR_SITE_CODE")) {
          if (transds.keys.contains("SUPPLIER")) {
            var evendorSiteDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where (a.INTENT <> 'SELL' AND  a.VENDOR_SITE_CODE IS NOT NULL)) I LEFT JOIN vendorSiteDFTbl le ON I.VENDOR_SITE_CODE = le.VENDOR_SITE_CODE AND I.DELIVERY_DATE_FROM between le.START_DATE AND le.END_DATE AND NVL(I.PAY_BU_ID,I.ORG_ID) = le.SUPP_ORG_ID AND I.SUPPLIER_ID = le.SUPPLIER_ID where le.VENDOR_SITE_CODE IS NULL")
              .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
                lit(ds.getOrElse("VENDOR_SITE_CODE", null))))
            var evendorSuppDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where (a.SUPPLIER IS NULL AND a.VENDOR_SITE_CODE IS NOT NULL)) I")
              .withColumn("Error_Message", lit(errMap.getOrElse("DI-SUPP-1021", null)))
            iErrorDF = evendorSiteDF.unionByName(evendorSuppDF,allowMissingColumns = true).unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
            //iErrorDF.show(false)
          } else {
            var evendorSiteDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where (a.INTENT <> 'SELL' AND  a.VENDOR_SITE_CODE IS NOT NULL)) I LEFT JOIN vendorSiteDFTbl le ON I.VENDOR_SITE_CODE = le.VENDOR_SITE_CODE AND I.DELIVERY_DATE_FROM between le.START_DATE AND le.END_DATE AND NVL(I.PAY_BU_ID,I.ORG_ID) = le.SUPP_ORG_ID where le.VENDOR_SITE_CODE IS NULL")
              .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
                lit(ds.getOrElse("VENDOR_SITE_CODE", null))))
            iErrorDF = evendorSiteDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
          }
        }

        if (transds.keys.contains("PAY_BU_NAME")) {
          var epayBuDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where (a.INTENT <> 'SELL' AND a.PAY_BU_NAME IS NOT NULL AND a.PAY_BU_NAME <> \"\")) I LEFT JOIN businessUnitsDFTbl le ON trim(I.PAY_BU_NAME) = le.NAME where le.ORG_ID IS NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("PAY_BU_NAME", null))))
          iErrorDF = epayBuDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        if (transds.keys.contains("PAY_CURRENCY")) {
          var epayCurrencyDF = sqlContext.sql("SELECT I.* from (Select a.* from tableDFTbl a where (a.INTENT <> 'SELL' AND a.PAY_CURRENCY IS NOT NULL AND a.PAY_CURRENCY <> \"\")) I LEFT JOIN currencyDFTbl le ON trim(I.PAY_CURRENCY) = le.NAME where le.CURRENCY_CODE IS NULL")
            .withColumn("Error_Message", regexp_replace(lit(errMap.getOrElse("DI-INV-1006", null)), lit(":COL"),
              lit(ds.getOrElse("PAY_CURRENCY", null))))
          iErrorDF = epayCurrencyDF.unionByName(iErrorDF,allowMissingColumns = true).repartition(2)
        }

        //var iDeliveryQtyDF = sqlContext.sql("SELECT I.* from tableDFTbl I INNER JOIN orderLinesTbl l ON (l.UOM='CPM' and nvl(l.BILLING_CHANNEL_ID,0) = nvl(I.BILLING_CHANNEL_ID,-1) and I.DELIVERED_QUANTITY = NULL) OR (l.UOM='CPC' and  nvl(l.BILLING_CHANNEL_ID,0) = nvl(I.BILLING_CHANNEL_ID,-1) and I.CLICKED_QUANTITY = NULL)")
        //  .withColumn("Error_Message", lit("Delivered Quantity is Mandatory for Lines with UOM as CPM or Clicked Quantity is Mandatory for Lines with UOM as CPC"))
        //iErrorDF = iDeliveryQtyDF.union(iErrorDF)
        println("Step 6 done all validations " + Calendar.getInstance().getTime())

        var iErrorDF1 = sqlContext.createDataFrame(iErrorDF.rdd, iErrorDF.schema)
        iErrorDF1.cache()
        println("iErrorDF1 partitions : +iErrorDF1.rdd.getNumPartitions+ iErrorDF1 records : " + iErrorDF1.count + " Time : " + Calendar.getInstance().getTime())
        iErrorDF1.createOrReplaceTempView("inValidDataTbl")

        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 7 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 8 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis

        var tmpValidDF = sqlContext.sql("SELECT a.* from tableDFTbl a LEFT JOIN inValidDataTbl b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        var validDF = sqlContext.createDataFrame(tmpValidDF.rdd, tmpValidDF.schema)
        validDF.cache()
        if (!contextName.equals("Not")) {
          var contextDF1 = validDF.withColumn("Error_Message", lit(null).cast(StringType))
          contextDF1 = ContextImport(contextDF1, spark, dbHost, conn.value, source, contextName,errMap)
          contextDF1.cache()
          iErrorDF1 = contextDF1.unionByName(iErrorDF1, allowMissingColumns = true).filter(col("Error_Message").isNotNull).repartition(2)
          validDF = contextDF1.filter(col("Error_Message").isNull)
        }
        println("validDF partitions : +validDF.rdd.getNumPartitions+ validDF records : " + validDF.count + " Time : " + Calendar.getInstance().getTime())
        if(standardPricing == "N") {
        validDF.createOrReplaceTempView("validDFTbl")
        }
        // validDF.write.format("delta").saveAsTable(s"$dbKey.validDelDF_$jobConcReqId")
        // println("written in delta: " + s"$dbKey.validDelDF_$jobConcReqId")
        if(standardPricing == "Y") {
          println("standard pricing logic")
          if (transds.keys.contains("BILL_AMOUNT") && transds.keys.contains("DELIVERED_QUANTITY")) {
            validDF.createOrReplaceTempView("inpvalidDFTblPr")
            val inpValDF = spark.sql("""select i.*,d.LINE_PRICE,d.PRICE_LIST from inpvalidDFTblPr i LEFT JOIN orderDeliveriesTbl d ON i.ORDER_ID = d.ORDER_ID AND I.LINE_ID = d.LINE_ID""").distinct()
            inpValDF.createOrReplaceTempView("inputValidPriceTbl")
            val validPriceDF = spark.sql("""select a.*,b.LIST_TYPE_CODE from inputValidPriceTbl a LEFT JOIN price_list_view b ON a.PRICE_LIST = b.PRICE_LIST_ID""").cache()
            println("validPriceDF")
            validPriceDF.show(false)
            validDF = validPriceDF
              .withColumn("DELIVERY_PRICE",when(col("LIST_TYPE_CODE") === "STANDARD",lit($"LINE_PRICE")))
              .withColumn("BILL_AMOUNT", when(col("LIST_TYPE_CODE") === "STANDARD",
                round(col("DELIVERED_QUANTITY") * col("LINE_PRICE"), 2)).otherwise(lit(null))
              )
              .withColumn("PRICING_RULE_ID", when(col("LIST_TYPE_CODE") === "STANDARD", lit(-1).cast(StringType)).otherwise(lit(null)))
              .withColumn("PRICED_DATE", current_date().cast(StringType))
              .withColumn("PRICED_QUANTITY", when(col("LIST_TYPE_CODE") === "STANDARD", col("DELIVERED_QUANTITY")).otherwise(null))
              .withColumn("PRICE_OVERRIDE", when(col("LIST_TYPE_CODE") === "STANDARD", lit("N")).otherwise(lit(null)))
              .withColumn("USER_PRICED_FLAG", lit("N"))
        validDF.createOrReplaceTempView("validDFTbl")
          }
        }
        //println("Step 12 " + Calendar.getInstance().getTime())

        if(AutoPopulatePricingCostingFlags == "Y") {
          if (transds.keys.contains("BILL_AMOUNT") && transds.keys.contains("DELIVERED_QUANTITY")) {
            println("Usage Auto Populate Pricing and Costing Flags is set to 'Y' in profile Option")
            validDF.show(false)
            validDF = validDF.withColumn("BILL_AMOUNT",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"PRICE".isNotNull && $"PRICE" =!= 0) &&
                  ($"BILL_AMOUNT".isNull || $"BILL_AMOUNT" === 0),
                  round(($"DELIVERED_QUANTITY" * $"PRICE"),2).cast(DecimalType(18, 2))
                ).otherwise($"BILL_AMOUNT").cast(DecimalType(18, 2))
              )
              .withColumn("USER_PRICED_FLAG",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"PRICE".isNotNull && $"PRICE" =!= 0), lit("Y")
                ).otherwise("N"))
          }
          else {
            println("Usage Auto Populate Pricing and Costing Flags is set to 'Y' in profile Option and Bill_amount is disabled")
            validDF = validDF
              .withColumn("BILL_AMOUNT",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"PRICE".isNotNull && $"PRICE" =!= 0),
                  round(($"DELIVERED_QUANTITY" * $"PRICE"),2).cast(DecimalType(18, 2))
                ).otherwise(lit(null)).cast(DecimalType(18, 2))
              )
              .withColumn("USER_PRICED_FLAG",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"PRICE".isNotNull && $"PRICE" =!= 0) &&
                  ($"BILL_AMOUNT".isNotNull && $"BILL_AMOUNT" =!= 0), lit("Y")
                ).otherwise("N")
              )
            println("validDF for bill_amount")
            validDF.show(false)
          }

          if (transds.keys.contains("PAYABLE_AMT") && transds.keys.contains("DELIVERED_QUANTITY")) {
            println("Usage Auto Populate Pricing and Costing Flags is set to 'Y' in profile Option")
            validDF = validDF.withColumn("PAYABLE_AMT",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"COST".isNotNull && $"COST" =!= 0) &&
                  ($"PAYABLE_AMT".isNull || $"PAYABLE_AMT" === 0),
                  round(($"DELIVERED_QUANTITY" * $"COST"),2).cast(DecimalType(18, 2))
                ).otherwise($"PAYABLE_AMT").cast(DecimalType(18, 2))
              )
              .withColumn("USER_COSTED_FLAG",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"COST".isNotNull && $"COST" =!= 0), lit("Y")
                ).otherwise("N")
              )
          }
          else {
            println("Usage Auto Populate Pricing and Costing Flags is set to 'Y' in profile Option and Payable_amount is disabled")
            validDF = validDF
              .withColumn("PAYABLE_AMT",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"COST".isNotNull && $"COST" =!= 0),
                  round(($"DELIVERED_QUANTITY" * $"COST"),2).cast(DecimalType(18, 2))
                ).otherwise(lit(null)).cast(DecimalType(18, 2))
              )
              .withColumn("USER_COSTED_FLAG",
                when(($"DELIVERED_QUANTITY".isNotNull && $"DELIVERED_QUANTITY" =!= 0) &&
                  ($"COST".isNotNull && $"COST" =!= 0) &&
                  ($"PAYABLE_AMT".isNotNull && $"PAYABLE_AMT" =!= 0), lit("Y")
                ).otherwise("N")
              )
            println("validDF for payable_amount")
            validDF.show(false)
          }
          validDF.createOrReplaceTempView("validDFTbl")
        }

        var adjustmentQry1: String =
          """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.DELIVERED_QUANTITY AS BILLED_DELIVERED_QUANTITY, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') = 'BILLED' AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.INTENT = 'SELL' AND
           I.DELIVERY_REFERENCE IS NOT NULL AND DL.DELIVERY_REFERENCE = I.DELIVERY_REFERENCE""";

        var adjustmentQry3: String =
          """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.DELIVERED_QUANTITY AS BILLED_DELIVERED_QUANTITY, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where (nvl(upper(DL.DELIVERY_STATUS),'DRAFT') = 'BILLED' OR nvl(upper(DL.PAYMENT_STATUS),'DRAFT') = 'PAID' OR nvl(upper(DL.PAYMENT_STATUS),'DRAFT') = 'PARTIAL_PAID') AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.INTENT != 'SELL' AND
           I.DELIVERY_REFERENCE IS NOT NULL AND DL.DELIVERY_REFERENCE = I.DELIVERY_REFERENCE""";

        var adjDF1 = sqlContext.sql(adjustmentQry1)
        var adjDF3 = sqlContext.sql(adjustmentQry3)
        adjDF1 = adjDF3.unionByName(adjDF1,allowMissingColumns = true).repartition(2)
        adjDF1.createOrReplaceTempView("adjustmentTbl1")

        if (transds.keys.contains("SOURCE")) {
          var adjustmentQry2: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.DELIVERED_QUANTITY AS BILLED_DELIVERED_QUANTITY, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') = 'BILLED' AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.DELIVERY_REFERENCE IS NULL AND I.INTENT = 'SELL' AND
           NVL(DL.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var adjustmentQry4: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.DELIVERED_QUANTITY AS BILLED_DELIVERED_QUANTITY, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where (nvl(upper(DL.DELIVERY_STATUS),'DRAFT') = 'BILLED' OR nvl(upper(DL.PAYMENT_STATUS),'DRAFT') = 'PAID' OR nvl(upper(DL.PAYMENT_STATUS),'DRAFT') = 'PARTIAL_PAID') AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND  I.INTENT != 'SELL' AND
           NVL(DL.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var adjDF2 = sqlContext.sql(adjustmentQry2)
          var adjDF4 = sqlContext.sql(adjustmentQry4)
          adjDF2 = adjDF4.unionByName(adjDF2,allowMissingColumns = true).repartition(2)
          adjDF2.createOrReplaceTempView("adjustmentTbl2")
          adjDF1 = adjDF2.unionByName(adjDF1,allowMissingColumns = true).repartition(2)
        }

        val adjDF11 = sqlContext.createDataFrame(adjDF1.rdd, adjDF1.schema)
        adjDF11.cache()
        println("adjDF11 partitions : +adjDF1.rdd.getNumPartitions+ adjDF11 records : " + adjDF1.count + " Time : " + Calendar.getInstance().getTime())

        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 8 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 9 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis

        adjDF11.createOrReplaceTempView("allValidAdjTbl2")

        /* multiline minimum changes*/

        var multilineMinDF = sqlContext.sql("SELECT  b.ord_caps_id, b.order_id, b.line_id from orderCapsGrpDFTbl b INNER JOIN allValidAdjTbl2 a ON a.order_id = b.order_id and a.line_id = b.line_id")
        multilineMinDF.createOrReplaceTempView("multilineMinDFTbl")

        var multilineMinDF12 = sqlContext.sql("SELECT  b.order_id, b.line_id, b.start_date, b.end_date from orderCapsDFTbl b INNER JOIN multilineMinDFTbl a ON a.ord_caps_id = b.ord_caps_id")
        multilineMinDF12.createOrReplaceTempView("multilineMinDFTbl12")

        var multilineMinDF1 = sqlContext.sql("SELECT a.order_id, a.line_id, MIN(a.start_date) as mlm_start_date, MAX(a.end_date) as mlm_end_date from multilineMinDFTbl12 a  GROUP BY a.order_id, a.line_id")
        multilineMinDF1.createOrReplaceTempView("multilineMinDFTbl1")

        var multilineErrorDF = sqlContext.sql("SELECT a.* from allValidAdjTbl2 a INNER JOIN multilineMinDFTbl1 b ON a.order_id = b.order_id and a.line_id = b.line_id and ((to_date(a.delivery_date_from) >= to_date(b.mlm_start_date) and to_date(a.delivery_date_from) <=  to_date(b.mlm_end_date)) or (to_date(a.delivery_date_to) >= to_date(b.mlm_start_date) and to_date(a.delivery_date_to) <= to_date(mlm_end_date)))")
        multilineErrorDF.createOrReplaceTempView("multilineMinDFTbl2")

        var adjustDF1 = sqlContext.sql("SELECT a.* from adjustmentTbl1 a LEFT JOIN multilineMinDFTbl2 b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        adjustDF1.createOrReplaceTempView("adjustmentTbl11")

        if (transds.keys.contains("SOURCE")) {
          var adjustDF2 = sqlContext.sql("SELECT a.* from adjustmentTbl2 a LEFT JOIN multilineMinDFTbl2 b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
          adjustDF2.createOrReplaceTempView("adjustmentTbl22")
        }

        /* multiline minimum changes*/
        var adjustmentDF1 = sqlContext.sql("select sum(nvl(BILLED_DELIVERED_QUANTITY,0)) AS TOTAL_DELIVERED_QUANTITY, DELIVERY_REFERENCE,LINE_ID FROM adjustmentTbl11 group by DELIVERY_REFERENCE,LINE_ID")
        adjustmentDF1.createOrReplaceTempView("adjustmentActTbl1")

        if (transds.keys.contains("SOURCE")) {
          var adjustmentDF2 = sqlContext.sql("select sum(nvl(BILLED_DELIVERED_QUANTITY,0)) AS TOTAL_DELIVERED_QUANTITY, ORDER_ID, LINE_ID, ORG_ID, TENANT_ID, SOURCE , DELIVERY_DATE_FROM, DELIVERY_DATE_TO FROM adjustmentTbl22 group by ORDER_ID,LINE_ID, ORG_ID,TENANT_ID,SOURCE,DELIVERY_DATE_FROM,DELIVERY_DATE_TO")
          adjustmentDF2.createOrReplaceTempView("adjustmentActTbl2")
        }

        var validAdj1 = sqlContext.sql("SELECT I.*, (I.DELIVERED_QUANTITY - DL.TOTAL_DELIVERED_QUANTITY) AS ACTL_DELIVERED_QUANTITY from validDFTbl I, adjustmentActTbl1 DL WHERE I.DELIVERY_REFERENCE IS NOT NULL AND DL.DELIVERY_REFERENCE = I.DELIVERY_REFERENCE AND DL.LINE_ID=I.LINE_ID")
        if (transds.keys.contains("SOURCE")) {
          var validAdj2 = sqlContext.sql("SELECT I.*, (I.DELIVERED_QUANTITY - DL.TOTAL_DELIVERED_QUANTITY) AS ACTL_DELIVERED_QUANTITY from validDFTbl I, adjustmentActTbl2 DL WHERE I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.DELIVERY_REFERENCE IS NULL AND NVL(DL.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)");
          validAdj1 = validAdj2.unionByName(validAdj1,allowMissingColumns = true).repartition(16)
        }

        validAdj1.createOrReplaceTempView("allValidAdjTbl1")
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 9 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 10 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis
        var updatetValidQry1: String =
          """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
     nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND
     I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.INTENT = 'SELL' AND
     I.DELIVERY_REFERENCE IS NOT NULL AND DL.DELIVERY_REFERENCE = I.DELIVERY_REFERENCE""";

        var updatetValidQry3: String =
          """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
     nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PAID'
     AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PARTIAL_PAID' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'CANCELED' AND
     I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND I.INTENT != 'SELL' AND
     I.DELIVERY_REFERENCE IS NOT NULL AND DL.DELIVERY_REFERENCE = I.DELIVERY_REFERENCE""";

        var updateValidDIDDF = sqlContext.sql(updatetValidQry1);
        var updateValidDIDDF3 = sqlContext.sql(updatetValidQry3);
        updateValidDIDDF = updateValidDIDDF3.unionByName(updateValidDIDDF,allowMissingColumns = true).repartition(16)

        if (transds.keys.contains("SOURCE")) {
          var updatetValidQry2: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
           nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND DL.DELIVERY_REFERENCE IS NULL AND I.INTENT = 'SELL' AND
           NVL(DL.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var updatetValidQry4: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
          nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PAID' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PARTIAL_PAID' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'CANCELED' AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND DL.DELIVERY_REFERENCE IS NULL AND I.INTENT != 'SELL' AND
           NVL(DL.SOURCE,'@@@') = NVL(I.SOURCE,'@@@') AND to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var updateValidDIDDF2 = sqlContext.sql(updatetValidQry2);
          var updateValidDIDDF4 = sqlContext.sql(updatetValidQry4);
          updateValidDIDDF2 = updateValidDIDDF4.unionByName(updateValidDIDDF2,allowMissingColumns = true)
          updateValidDIDDF = updateValidDIDDF2.unionByName(updateValidDIDDF,allowMissingColumns = true).repartition(16)
        } else {
          var updatetValidQry2: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
     nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND
     I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND DL.DELIVERY_REFERENCE IS NULL AND I.INTENT = 'SELL' AND
      to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var updatetValidQry4: String =
            """SELECT I.*, DL.DELIVERY_ID AS ADJ_DELIVERY_ID, DL.BILLING_SCH_ID as BILLING_SCH_ID, DL.BATCH_NUMBER from validDFTbl I, orderDeliveriesTbl DL where nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'BILLED' AND
    nvl(upper(DL.DELIVERY_STATUS),'DRAFT') != 'CANCELED' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PAID' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'PARTIAL_PAID' AND nvl(upper(DL.PAYMENT_STATUS),'DRAFT') != 'CANCELED' AND
           I.LINE_ID = DL.LINE_ID AND I.ORDER_ID = DL.ORDER_ID AND I.ORG_ID = DL.ORG_ID AND I.TENANT_ID = DL.TENANT_ID AND DL.DELIVERY_REFERENCE IS NULL AND I.INTENT != 'SELL' AND
            to_date(DL.DELIVERY_DATE_FROM) = to_date(I.DELIVERY_DATE_FROM) AND to_date(DL.DELIVERY_DATE_TO) = to_date(I.DELIVERY_DATE_TO)""";

          var updateValidDIDDF2 = sqlContext.sql(updatetValidQry2);
          var updateValidDIDDF4 = sqlContext.sql(updatetValidQry4);
          updateValidDIDDF2 = updateValidDIDDF4.unionByName(updateValidDIDDF2,allowMissingColumns = true)
          updateValidDIDDF = updateValidDIDDF2.unionByName(updateValidDIDDF,allowMissingColumns = true).repartition(16)
        }

        updateValidDIDDF.createOrReplaceTempView("updateValidDIDTbl")
        var updateAllValidDF = sqlContext.sql("SELECT a.* from updateValidDIDTbl a LEFT JOIN allValidAdjTbl1 b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        var updateAllAdjDF = sqlContext.sql("SELECT a.*, b.ACTL_DELIVERED_QUANTITY from updateValidDIDTbl a INNER JOIN allValidAdjTbl1 b ON a.uniqueID = b.uniqueID")
        updateAllAdjDF = updateAllAdjDF.withColumn("DELIVERED_QUANTITY", col("ACTL_DELIVERED_QUANTITY"))
        updateAllAdjDF.createOrReplaceTempView("updateAllAdjDFTbl")
        var updateAllAdjDF1 = sqlContext.sql("SELECT * from updateAllAdjDFTbl").drop("ACTL_DELIVERED_QUANTITY")
        updateAllValidDF = updateAllAdjDF1.unionByName(updateAllValidDF,allowMissingColumns = true).repartition(16)

        var allValidAdjAll = sqlContext.sql("SELECT a.* from allValidAdjTbl1 a LEFT JOIN updateValidDIDTbl b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        allValidAdjAll.cache()
        allValidAdjAll.createOrReplaceTempView("allValidAdjTbl")

        var allValidAdj = allValidAdjAll.filter((col("ACTL_DELIVERED_QUANTITY") !== 0) && (col("INTENT") === "SELL"))
        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 10 Time taken : " + (Eduration - Sduration) / 1000.0)

        println("Step 11 " + Calendar.getInstance().getTime())
        Sduration = Calendar.getInstance().getTimeInMillis

        var zeroQtyDF = sqlContext.sql("SELECT I.* from allValidAdjTbl I where nvl(I.ACTL_DELIVERED_QUANTITY, 0) = 0")
          .drop("ACTL_DELIVERED_QUANTITY")
          .withColumn("Error_Message", lit(errMap.getOrElse("DI-ADJ-ZQTY-1011", null)))

        var iErrorDF2 = sqlContext.sql("SELECT I.* from inValidDataTbl I")
        iErrorDF2 = zeroQtyDF.unionByName(iErrorDF2,true).repartition(2)

        var allErrAdj = allValidAdjAll.filter((col("ACTL_DELIVERED_QUANTITY") !== 0) && (col("INTENT") !== "SELL"))
          .drop("ACTL_DELIVERED_QUANTITY")
          .withColumn("Error_Message", lit(errMap.getOrElse("DI-ADJ-OT-1012", null)))
        iErrorDF2 = allErrAdj.unionByName(iErrorDF2,allowMissingColumns = true).repartition(2)

        val del_status_qry = s"""(select LOOKUP_CODE from adorb.CORE_LOOKUP_VALUES where LOOKUP_TYPE = 'DELIVERY_STATUS' and ATTRIBUTE5='Y') del_status"""
        val delivery_status = spark.read.jdbc(dbHost, del_status_qry, conn.value).map(r => "'" + r.getString(0) + "'").collect.toSet.mkString(", ")

        if (transds.keys.contains("DELIVERY_STATUS")) {
          updateAllValidDF.createOrReplaceTempView("updateAllValidTbl")
          updateAllValidDF = sqlContext.sql(s"SELECT a.* from updateAllValidTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') in ($delivery_status)").repartition(2)
          var errorStatusDF = sqlContext.sql(s"SELECT a.* from updateAllValidTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') not in ($delivery_status)")
            .drop("ACTL_DELIVERED_QUANTITY").drop("ADJ_DELIVERY_ID").drop("BILLING_SCH_ID").drop("BATCH_NUMBER")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-UPD-STS-1013", null)))
          iErrorDF2 = errorStatusDF.unionByName(iErrorDF2,allowMissingColumns = true).repartition(2)

          allValidAdj.createOrReplaceTempView("allAdjTbl")
          allValidAdj = sqlContext.sql(s"SELECT a.* from allAdjTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') in ($delivery_status)")
          //          if(isBatch){
          //            allValidAdj.columns foreach {x =>
          //              allValidAdj = allValidAdj.withColumn(x, allValidAdj(x).cast(StringType))
          //            }
          //          }
          var errorAdjStatusDF = sqlContext.sql(s"SELECT a.* from allAdjTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') not in ($delivery_status)")
            .drop("ACTL_DELIVERED_QUANTITY")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-ADJ-STS-1014", null)))
          iErrorDF2 = errorAdjStatusDF.unionByName(iErrorDF2,allowMissingColumns = true).repartition(2)
        }

        Sduration = Calendar.getInstance().getTimeInMillis
        val billingSchedules = s"""(select bsa.BILLING_SCH_ID, bsa.bill_run_id, brh.STATUS from adorb.billing_schedules_all bsa , bill_run_header brh where brh.bill_run_id = bsa.bill_run_id and brh.status in ('Draft', 'In Review','Process Error')) billing_schedules_all"""
        val billingSchedulesDF = spark.read.jdbc(dbHost, billingSchedules, conn.value).repartition(8)
        billingSchedulesDF.cache()
        //println("billingSchedulesDF Partitions : +billingSchedulesDF.rdd.getNumPartitions+ billingSchedulesDF records : " + billingSchedulesDF.count() + " Time : " + Calendar.getInstance().getTime())
        Eduration = Calendar.getInstance().getTimeInMillis
        println("billingSchedulesDF Time taken : " + (Eduration - Sduration) / 1000.0)
        billingSchedulesDF.createOrReplaceTempView("billingSchedulesTbl")

        //ADGIT-9046 -- If Bill Run is in progress delivery cannot be updated
        if (billRunFlag == "Y") {
          println("Checking if Deliveries are in Bill Run")
          updateAllValidDF.createOrReplaceTempView("updateAllValidDFTbl")
          updateAllValidDF = sqlContext.sql(
            s"""SELECT a.*, b.BILL_RUN_ID AS PROG_BILL_RUN_ID from updateAllValidDFTbl a
               |LEFT JOIN billingSchedulesTbl b ON a.BILLING_SCH_ID = b.BILLING_SCH_ID""".stripMargin)
          val errorBillRunDF = updateAllValidDF.filter($"PROG_BILL_RUN_ID".isNotNull)
            .drop("ACTL_DELIVERED_QUANTITY").drop("ADJ_DELIVERY_ID").drop("BILLING_SCH_ID").drop("BATCH_NUMBER")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-BRUN-1015", null)))
            .drop("PROG_BILL_RUN_ID")
          updateAllValidDF = updateAllValidDF.filter($"PROG_BILL_RUN_ID".isNull).drop("PROG_BILL_RUN_ID").repartition(2)
          iErrorDF2 = errorBillRunDF.unionByName(iErrorDF2,true).repartition(2)
        }

        //ADGIT-9105 : Adding request ID to audit column
        updateAllValidDF = updateAllValidDF.withColumn("BATCH_NUMBER", when($"BATCH_NUMBER".isNotNull,
          concat($"BATCH_NUMBER", lit("|"), lit(jobConcReqId))).otherwise(lit(jobConcReqId)))
          .repartition(2)

        var costAdjDF = sqlContext.sql("SELECT I.* from allValidAdjTbl I where I.INTENT != 'SELL'").drop("ACTL_DELIVERED_QUANTITY")
          .withColumn("Error_Message", lit(errMap.getOrElse("DI-PADJ-1016", null)))
        iErrorDF2 = costAdjDF.unionByName(iErrorDF2, true).repartition(2)

        var updateValidDF = sqlContext.sql("SELECT * from updateValidDIDTbl").drop("ADJ_DELIVERY_ID").drop("BILLING_SCH_ID")
        updateValidDF.createOrReplaceTempView("updateValidDFTbl")

        /* multiline minimum changes*/
        var insertValDFF = sqlContext.sql("SELECT a.* from validDFTbl a LEFT JOIN multilineMinDFTbl2 b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        insertValDFF.createOrReplaceTempView("insertValDFFTbl")

        var insertValDF = sqlContext.sql("SELECT a.* from insertValDFFTbl a LEFT JOIN updateValidDFTbl b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL")
        insertValDF.createOrReplaceTempView("insertValDFTbl")

        var insertValidDF = sqlContext.sql("SELECT a.* from insertValDFTbl a LEFT JOIN allValidAdjTbl2 b ON a.uniqueID = b.uniqueID where b.uniqueID is NULL").repartition(16)
        println("insertValidDF " + Calendar.getInstance().getTime())

        if (transds.keys.contains("DELIVERY_STATUS")) {
          insertValidDF.createOrReplaceTempView("insertValidDFTbl")
          insertValidDF = sqlContext.sql(s"SELECT a.* from insertValidDFTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') in ($delivery_status)")
          var errStatusDF = sqlContext.sql(s"SELECT a.* from insertValidDFTbl a where nvl(a.DELIVERY_STATUS,'DRAFT') not in ($delivery_status)")
            .withColumn("Error_Message", lit(errMap.getOrElse("DI-ADJ-STS-1014", null)))
            .drop("BATCH_NUMBER")
          iErrorDF2 = errStatusDF.unionByName(iErrorDF2,true).repartition(2)
        }

        /* multiline minimum changes*/
        var multilineError = sqlContext.sql("SELECT * from multilineMinDFTbl2").drop("ADJ_DELIVERY_ID").drop("BILLED_DELIVERED_QUANTITY")
          .withColumn("Error_Message", lit(errMap.getOrElse("DI-MLINE-1017", null)))
          .drop("BATCH_NUMBER")
        iErrorDF2 = multilineError.unionByName(iErrorDF2,true).repartition(2)


        iErrorDF2.createOrReplaceTempView("inValidDataTbl11")
        //iErrorDF.cache()
        var edf2 = iErrorDF2.groupBy("uniqueID")
          .agg(concat_ws(",", collect_list(col("Error_Message"))) as "Error_Message")
        edf2.createOrReplaceTempView("inValidDataTbl2")
        var scr = sqlContext.sql("SELECT a.* from inValidDataTbl11 a").dropDuplicates("uniqueID")
        scr.createOrReplaceTempView("inValidDataTbl1")
        var scr1 = sqlContext.sql("SELECT a.*,b.Error_Message AS Error_Message1 from inValidDataTbl1 a, inValidDataTbl2 b where a.uniqueID = b.uniqueID")
        scr1.createOrReplaceTempView("inValidDataTbl3")

        var errorQry: String = "SELECT"
        var len: Int = arrayList.length - 2
        for (x <- 0 to len) {
          errorQry += " a." + arrayList(x) + ","
        }
        errorQry += " b.Error_Message1 AS Error_Message from allInputDFTbl a, inValidDataTbl3 b where a.uniqueID = b.uniqueID"
        println("errorQry " + errorQry)
        var edf1 = sqlContext.sql(errorQry)
        val edf = sqlContext.createDataFrame(edf1.rdd, edf1.schema)
        //edf.show(false)
        edf.cache()
        errorCount = edf.count().toInt;
        println(" errorCount :" + errorCount)

        if (isBatch) {
          println("Updating error status & message for ERROR records in IFACE")
          val updQry: String =
            s"""update adorb.ORDER_DELIVERIES_IFACE set IFACE_STATUS = 'ERROR', ERROR_MESSAGE = ?, LAST_UPDATE_DATE = SYSDATE
               |where BATCH_NUMBER = $batchNumber AND IFACE_ID = ?""".stripMargin
          try {
            edf.foreachPartition { batch: Iterator[Row] =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(updQry)
              batch.grouped(5000).foreach { session =>
                session.foreach { x =>
                  st.setString(1, x.getAs("Error_Message").toString)
                  st.setString(2, x.getAs("IFACE_ID").toString)
                  st.addBatch()
                }
                st.executeBatch()
                dbc.commit()
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Failed while Updating Iface " + ex.fillInStackTrace())
              jobStatusMsg = ex.toString()
              jobStatus = false
            }
          }

          println("Updating error status & message for PROCESSED records in IFACE")
          val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
          dbc.setAutoCommit(false)
          val st: PreparedStatement = dbc.prepareStatement(
            s"""update adorb.ORDER_DELIVERIES_IFACE SET IFACE_STATUS = 'PROCESSED', LAST_UPDATE_DATE = SYSDATE
               | WHERE BATCH_NUMBER = $batchNumber AND NVL(IFACE_STATUS, 'A') <> 'ERROR'""".stripMargin)
          st.execute()
          dbc.commit()
          dbc.close()
        }


        successCount = totalCount - errorCount
        println(" successCount :" + successCount)

        Eduration = Calendar.getInstance().getTimeInMillis
        println("Step 11 Time taken : " + (Eduration - Sduration) / 1000.0)
        val petime = Calendar.getInstance().getTimeInMillis
        println("Program Time taken : " + (petime - pstime) / 1000.0)
        //        if(isBatch){
        //          updateAllValidDF.columns foreach {x =>
        //            updateAllValidDF = updateAllValidDF.withColumn(x, updateAllValidDF(x).cast(StringType))
        //          }
        //        }
        //updateAllValidDF.show(false)
        updateAllValidDF.cache()
        println("Step 15 " + Calendar.getInstance().getTime())
        // code to mark line as refresh

        //val upValidDF = sqlContext.createDataFrame(updateAllValidDF.rdd, updateAllValidDF.schema)
        val cols = updateAllValidDF.columns
        if (updateAllValidDF.count() > 0) {
          updateAllValidDF.createOrReplaceTempView("updateAllValidDFTbl")

          var refreshDF = sqlContext.sql("SELECT a.LINE_ID, a.ORDER_ID, a.BILLING_SCH_ID, b.bill_run_id AS bill_run_id from updateAllValidDFTbl a, billingSchedulesTbl b where a.BILLING_SCH_ID = b.BILLING_SCH_ID")
          refreshDF.createOrReplaceTempView("refreshDFTbl")

          var lineRefreshDF = sqlContext.sql("SELECT a.LINE_ID, a.ORDER_ID, a.BILLING_SCH_ID, b.bill_run_id AS bill_run_id from refreshDFTbl a, billingSchedulesTbl b where a.bill_run_id = b.bill_run_id and b.STATUS = 'In Review'")

          //---------------------------- Deleting existing Supplier schedules in case vendor site modification -------------------------------------------------------
          if (ds.contains("VENDOR_SITE_CODE")) {


            var deletSupQry: String =
              """select oda.line_id,oda.supplier_site_id from orderDeliveriesTbl oda, updateAllValidDFTbl updtl
									where updtl.ADJ_DELIVERY_ID = oda.delivery_id
									AND  updtl.supplier_site_id <>  oda.supplier_site_id""";

            var deletSupDF = sqlContext.sql(deletSupQry)

            val deletSupDFCount = deletSupDF.count()
            var deleteQry: String =
              """ DELETE payment_schedules_all a
								   WHERE  a.line_id            = ?
								   AND    a.SUPPLIER_SITE_ID   = ?
								   AND    a.payment_sch_status = 'SCHEDULED'
								   AND    a.payment_run_id IS NULL """;
            try {
              if (deletSupDFCount > 0) {
                deletSupDF.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
                  val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
                  dbc.setAutoCommit(false);
                  val st: PreparedStatement = dbc.prepareStatement(deleteQry)
                  var i = 0
                  var j = 1
                  val now = Calendar.getInstance().getTime()
                  var curFormat = new SimpleDateFormat("yyyy-MM-dd")
                  var curFormatWTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                  var dtFormat = new SimpleDateFormat("yyyy-MM-dd")
                  batch.grouped(5000).foreach { session =>
                    session.foreach { x =>
                      st.setBigDecimal(1, x.getAs("LINE_ID"))
                      st.setBigDecimal(2, x.getAs("SUPPLIER_SITE_ID"))
                      st.addBatch();
                      //  println("Update record no:  " + j)
                      j = j + 1
                    }
                    st.executeBatch()
                    dbc.commit()
                    i = i + 1
                  }
                  dbc.close()
                }
              }
            } catch {
              case ex: Exception => {
                println("Exception Stack Trace: " + ex.printStackTrace())
                // println("Exception String: " + ex.toString())
                jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
                jobStatus = false
              }
            }

            var deleteQry2: String =
              """ DELETE PAYMENT_SCH_DELIVERY_ALL
									 WHERE   line_id           = ?
									 AND     supplier_site_id  = ?
									  AND    status           <> 'PAID' """;
            try {
              if (deletSupDFCount > 0) {
                deletSupDF.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
                  val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
                  dbc.setAutoCommit(false);
                  val st: PreparedStatement = dbc.prepareStatement(deleteQry2)
                  var i = 0
                  var j = 1
                  val now = Calendar.getInstance().getTime()
                  var curFormat = new SimpleDateFormat("yyyy-MM-dd")
                  var curFormatWTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                  var dtFormat = new SimpleDateFormat(dateFormat1) //("yyyy-MM-dd")
                  batch.grouped(5000).foreach { session =>
                    session.foreach { x =>
                      st.setBigDecimal(1, x.getAs("LINE_ID"))
                      st.setBigDecimal(2, x.getAs("SUPPLIER_SITE_ID"))
                      st.addBatch();
                      //  println("Update record no:  " + j)
                      j = j + 1
                    }
                    st.executeBatch()
                    dbc.commit()
                    i = i + 1
                  }
                  dbc.close()
                }
              }
            } catch {
              case ex: Exception => {
                println("Exception Stack Trace: " + ex.printStackTrace())
                //println("Exception String: " + ex.toString())
                jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
                jobStatus = false
              }
            }
          }

          // end of code to mark line as refresh
          println("Step 16 " + Calendar.getInstance().getTime())
          println("update the existing records ")
          //updateAllValidDF.show(false)
          var updateQry: String =
            """ UPDATE ORDER_DELIVERIES_ALL SET LINE_ID = ?, SOURCE = ?,
                                DELIVERED_QUANTITY = ?, CLICKED_QUANTITY = ?, DELIVERY_DATE_FROM = ?, DELIVERY_REFERENCE = ?, COST = ?,
                                LAST_UPDATE_DATE = ?, LAST_UPDATED_BY = ?, ORG_ID = ?, TENANT_ID = ?, ATTRIBUTE_CONTEXT = ?, ATTRIBUTE1_D = ?,
                                ATTRIBUTE2_D = ?, ATTRIBUTE3_D = ?, ATTRIBUTE4_D = ?, ATTRIBUTE5_D = ?, ATTRIBUTE1_N = ?, ATTRIBUTE2_N = ?, ATTRIBUTE3_N = ?, ATTRIBUTE4_N = ?,
                                ATTRIBUTE5_N = ?, ATTRIBUTE1_V = ?, ATTRIBUTE2_V = ?, ATTRIBUTE3_V = ?, ATTRIBUTE4_V = ?, ATTRIBUTE5_V = ?, ATTRIBUTE6_V = ?, ATTRIBUTE7_V = ?,
                                ATTRIBUTE8_V = ?, ATTRIBUTE9_V = ?, ATTRIBUTE10_V = ?, ATTRIBUTE11_V = ?, ATTRIBUTE12_V = ?, ATTRIBUTE13_V = ?, ATTRIBUTE14_V = ?, ATTRIBUTE15_V = ?,
                                DELIVERY_TYPE = ?, MAKE_GOOD_QUANTITY = ?, BONUS_QUANTITY = ?, REPORT_DATE = ?, DELIVERY_DATE_TO = ?, LEGACY_FROM_DATE = ?, LEGACY_TO_DATE = ?, ORDER_ID = ?,
                                PRICING_ATTRIBUTE1 = ?, OVERAGE = ?, PRICING_ATTRIBUTE2 = ?, PRICING_ATTRIBUTE3 = ?, PRICING_ATTRIBUTE4 = ?, PRICING_ATTRIBUTE5 = ?,
                                PRICING_ATTRIBUTE6 = ?, PRICING_ATTRIBUTE7 = ?, PRICING_ATTRIBUTE8 = ?, PRICING_ATTRIBUTE9 = ?, PRICING_ATTRIBUTE10 = ?,
                                TRACKING_OPTIONS = ?,  PRICING_ATTRIBUTE11 = ?, PRICING_ATTRIBUTE12 = ?,
                                PRICING_ATTRIBUTE13 = ?, PRICING_ATTRIBUTE14 = ?, PRICING_ATTRIBUTE15 = ?, PRICING_ATTRIBUTE16 = ?, PRICING_ATTRIBUTE17 = ?,
                                PRICING_ATTRIBUTE18 = ?, PRICING_ATTRIBUTE19 = ?, PRICING_ATTRIBUTE20 = ?, PRICE = ?,  DELIVERY_PRICE = ?,
                                PRICING_ATTRIBUTE21 = ?, PRICING_ATTRIBUTE22 = ?, PRICING_ATTRIBUTE23 = ?, PRICING_ATTRIBUTE24 = ?, PRICING_ATTRIBUTE25 = ?,
                                PRICING_ATTRIBUTE26 = ?, PRICING_ATTRIBUTE27 = ?, PRICING_ATTRIBUTE28 = ?, PRICING_ATTRIBUTE29 = ?, PRICING_ATTRIBUTE30 = ?,
                                LEGAL_ENTITY_ID = ?, UOM_CODE = ?, CURRENCY_CODE = ?, COMPONENT = ?, SELL_TO_CUST_ORIG_SYS_REF = ?, SELL_TO_SITE_ORIG_SYS_REF = ?,
                                REQUEST_ID = ?, FIN_APP_ORG_ID  = ?, SELL_TO_SITE_NUMBER = ?, SELL_TO_CUSTOMER_NUMBER = ?, PRICING_RULE_ID = ?,
                                COSTING_RULE_ID = ?, BILL_AMOUNT = ?, PAYABLE_AMT = ?, ERROR_MESSAGE = ?, PRICED_QUANTITY = ?, PRICED_DATE = ?,
                                BILLING_SCH_ID = ?, PRICE_OVERRIDE = ?, BATCH_NUMBER = ?, PAYMENT_INVOICE_NUMBER = ?, SUPPLIER_SITE_ID = ?,
                                ATTRIBUTE6_N = ?, ATTRIBUTE7_N = ?, ATTRIBUTE8_N = ?, ATTRIBUTE9_N = ?, ATTRIBUTE10_N = ?, ATTRIBUTE6_D = ?, ATTRIBUTE7_D = ?, ATTRIBUTE8_D = ?,
                                ATTRIBUTE9_D = ?, ATTRIBUTE10_D = ?, ATTRIBUTE16_V = ?, ATTRIBUTE17_V  = ?, ATTRIBUTE18_V  = ?, ATTRIBUTE19_V  = ?, ATTRIBUTE20_V  = ?, ATTRIBUTE21_V  = ?,
                                ATTRIBUTE22_V  = ?, ATTRIBUTE23_V  = ?, ATTRIBUTE24_V  = ?, ATTRIBUTE25_V  = ?, ATTRIBUTE26_V  = ?, ATTRIBUTE27_V  = ?, ATTRIBUTE28_V  = ?,
                                ATTRIBUTE29_V  = ?, ATTRIBUTE30_V  = ?, ATTRIBUTE31_V  = ?, ATTRIBUTE32_V  = ?, ATTRIBUTE33_V  = ?, ATTRIBUTE34_V  = ?, ATTRIBUTE35_V  = ?,
                                ATTRIBUTE36_V  = ?, ATTRIBUTE37_V  = ?, ATTRIBUTE38_V  = ?, ATTRIBUTE39_V  = ?, ATTRIBUTE40_V  = ?, DELIVERY_STATUS = ?, SOURCE_ID = ?, PAYMENT_SCH_STATUS = ?,
                                PAYMENT_STATUS = ?, COSTED_DATE = ?, CREATIVE_IDENTIFIER = ?, CREATIVE_NAME = ?, ADVERTISER = ?, CAMPAIGN_NAME = ?, CAMPAIGN_IDENTIFIER = ?,
                                PAY_ORG_ID = ?,PAY_CURRENCY =?, COST_OVERRIDE = ?, USER_PRICED_FLAG = ?, USER_COSTED_FLAG = ?, AUDIT_REQ_ID = ?,
                                HIERARCHY_ATTRIBUTE1 = ?, HIERARCHY_ATTRIBUTE1_V = ?, HIERARCHY_ATTRIBUTE2 = ?, HIERARCHY_ATTRIBUTE2_V = ?,
                                HIERARCHY_ATTRIBUTE3 = ?, HIERARCHY_ATTRIBUTE3_V = ?, HIERARCHY_ATTRIBUTE4 = ?, HIERARCHY_ATTRIBUTE4_V = ?,
                                HIERARCHY_ATTRIBUTE5 = ?, HIERARCHY_ATTRIBUTE5_V = ?, SUPPLIER_ID = ?, ASSET_SERIAL_NUMBER = ?, ASSET_TXN_NO = ?,
                                ASSET_BOOKING_REF_NO = ?, ASSET_ASSET_TYPE = ?, ASSET_START_DATE = ?,ASSET_END_DATE = ?,ASSET_CHKOUT_LOCATION = ?,
                                REV_EVENT_FLAG = ?,ASSET_NUMBER = ?, COST_LINE_TYPE = ?, COST_COMPONENT_NAME = ?, EXCHANGE_RATE  = ?, COST_REFRESH_FLAG = ?, COST_TRANS_CURRENCY_CODE = ?, EXCHANGE_RATE_DATE = ?,
                                REVENUE_LINE_TYPE = ?
                WHERE DELIVERY_ID = ?"""
          //updateAllValidDF.show(false)
          try {
            updateAllValidDF.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(updateQry)
              var i = 0
              var j = 1
              val now = Calendar.getInstance().getTime()
              var curFormat = new SimpleDateFormat("yyyy-MM-dd")
              var curFormatWTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
              var dtFormat = new SimpleDateFormat(dateFormat1)
              batch.grouped(5000).foreach { session =>
                session.foreach { x =>
                  var pr = cds.getOrElse(x.getAs("ORDER_CURRENCY_CODE"), "2").toInt
                  st.setBigDecimal(1, x.getAs("LINE_ID"))
                  if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                    st.setString(2, x.getAs("SOURCE"))
                  } else {
                    st.setString(2, null)
                  }
                  if (transds.keys.contains("DELIVERED_QUANTITY") && x.getAs("DELIVERED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(3, x.getAs("DELIVERED_QUANTITY"))
                    } else {
                      st.setString(3, x.getAs("DELIVERED_QUANTITY").toString())
                    }
                  } else {
                    st.setString(3, null)
                  }
                  if (transds.keys.contains("CLICKED_QUANTITY") && x.getAs("CLICKED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(4, x.getAs("CLICKED_QUANTITY"))
                    } else {
                      st.setString(4, x.getAs("CLICKED_QUANTITY").toString())
                    }
                  } else {
                    st.setString(4, null)
                  }

                  if (isBatch) {
                    st.setTimestamp(5, x.getAs("DELIVERY_DATE_FROM"))
                  } else {
                    var fdt = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                    st.setDate(5, fdt)
                  }

                  if (transds.keys.contains("DELIVERY_REFERENCE") && x.getAs("DELIVERY_REFERENCE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_REFERENCE"))) {
                    st.setString(6, x.getAs("DELIVERY_REFERENCE"))
                  } else {
                    st.setString(6, null)
                  }
                  if (colds.contains("COST")) {
                    if (x.getAs("COST") != null) {
                      if (isBatch) {
                        st.setBigDecimal(7, x.getAs("COST"))
                      } else {
                        st.setString(7, x.getAs("COST").toString())
                      }
                    } else {
                      st.setString(7, null)
                    }
                  } else {
                    st.setString(7, null)
                  }
                  var dt = new java.sql.Timestamp(now.getTime())
                  st.setTimestamp(8, dt)
                  st.setString(9, "-1")
                  st.setBigDecimal(10, x.getAs("ORG_ID"))
                  st.setBigDecimal(11, x.getAs("TENANT_ID"))
                  if (transds.keys.contains("ATTRIBUTE_CONTEXT") && x.getAs("ATTRIBUTE_CONTEXT") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE_CONTEXT"))) {
                    st.setString(12, x.getAs("ATTRIBUTE_CONTEXT"))
                  } else {
                    st.setString(12, null)
                  }

                  if (transds.keys.contains("ATTRIBUTE1_D") && x.getAs("ATTRIBUTE1_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(13, x.getAs("ATTRIBUTE1_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE1_D"))))
                      st.setDate(13, d1)
                    }
                  } else {
                    st.setDate(13, null)
                  }

                  if (transds.keys.contains("ATTRIBUTE2_D") && x.getAs("ATTRIBUTE2_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(14, x.getAs("ATTRIBUTE2_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE2_D"))))
                      st.setDate(14, d1)
                    }
                  } else {
                    st.setDate(14, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_D") && x.getAs("ATTRIBUTE3_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(15, x.getAs("ATTRIBUTE3_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE3_D"))))
                      st.setDate(15, d1)
                    }
                  } else {
                    st.setDate(15, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_D") && x.getAs("ATTRIBUTE4_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(16, x.getAs("ATTRIBUTE4_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE4_D"))))
                      st.setDate(16, d1)
                    }
                  } else {
                    st.setDate(16, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_D") && x.getAs("ATTRIBUTE5_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(17, x.getAs("ATTRIBUTE5_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE5_D"))))
                      st.setDate(17, d1)
                    }
                  } else {
                    st.setDate(17, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE1_N") && x.getAs("ATTRIBUTE1_N") != null) {
                    st.setString(18, x.getAs("ATTRIBUTE1_N").toString())
                  } else {
                    st.setString(18, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE2_N") && x.getAs("ATTRIBUTE2_N") != null) {
                    st.setString(19, x.getAs("ATTRIBUTE2_N").toString())
                  } else {
                    st.setString(19, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_N") && x.getAs("ATTRIBUTE3_N") != null) {
                    st.setString(20, x.getAs("ATTRIBUTE3_N").toString())
                  } else {
                    st.setString(20, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_N") && x.getAs("ATTRIBUTE4_N") != null) {
                    st.setString(21, x.getAs("ATTRIBUTE4_N").toString())
                  } else {
                    st.setString(21, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_N") && x.getAs("ATTRIBUTE5_N") != null) {
                    st.setString(22, x.getAs("ATTRIBUTE5_N").toString())
                  } else {
                    st.setString(22, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE1_V") && x.getAs("ATTRIBUTE1_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE1_V"))) {
                    st.setString(23, x.getAs("ATTRIBUTE1_V").toString())
                  } else {
                    st.setString(23, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE2_V") && x.getAs("ATTRIBUTE2_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE2_V"))) {
                    st.setString(24, x.getAs("ATTRIBUTE2_V").toString())
                  } else {
                    st.setString(24, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_V") && x.getAs("ATTRIBUTE3_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE3_V"))) {
                    st.setString(25, x.getAs("ATTRIBUTE3_V").toString())
                  } else {
                    st.setString(25, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_V") && x.getAs("ATTRIBUTE4_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE4_V"))) {
                    st.setString(26, x.getAs("ATTRIBUTE4_V").toString())
                  } else {
                    st.setString(26, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_V") && x.getAs("ATTRIBUTE5_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE5_V"))) {
                    st.setString(27, x.getAs("ATTRIBUTE5_V").toString())
                  } else {
                    st.setString(27, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_V") && x.getAs("ATTRIBUTE6_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE6_V"))) {
                    st.setString(28, x.getAs("ATTRIBUTE6_V").toString())
                  } else {
                    st.setString(28, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_V") && x.getAs("ATTRIBUTE7_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE7_V"))) {
                    st.setString(29, x.getAs("ATTRIBUTE7_V").toString())
                  } else {
                    st.setString(29, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_V") && x.getAs("ATTRIBUTE8_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE8_V"))) {
                    st.setString(30, x.getAs("ATTRIBUTE8_V").toString())
                  } else {
                    st.setString(30, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_V") && x.getAs("ATTRIBUTE9_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE9_V"))) {
                    st.setString(31, x.getAs("ATTRIBUTE9_V").toString())
                  } else {
                    st.setString(31, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_V") && x.getAs("ATTRIBUTE10_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE10_V"))) {
                    st.setString(32, x.getAs("ATTRIBUTE10_V").toString())
                  } else {
                    st.setString(32, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE11_V") && x.getAs("ATTRIBUTE11_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE11_V"))) {
                    st.setString(33, x.getAs("ATTRIBUTE11_V").toString())
                  } else {
                    st.setString(33, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE12_V") && x.getAs("ATTRIBUTE12_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE12_V"))) {
                    st.setString(34, x.getAs("ATTRIBUTE12_V").toString())
                  } else {
                    st.setString(34, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE13_V") && x.getAs("ATTRIBUTE13_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE13_V"))) {
                    st.setString(35, x.getAs("ATTRIBUTE13_V").toString())
                  } else {
                    st.setString(35, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE14_V") && x.getAs("ATTRIBUTE14_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE14_V"))) {
                    st.setString(36, x.getAs("ATTRIBUTE14_V").toString())
                  } else {
                    st.setString(36, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE15_V") && x.getAs("ATTRIBUTE15_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE15_V"))) {
                    st.setString(37, x.getAs("ATTRIBUTE15_V").toString())
                  } else {
                    st.setString(37, null)
                  }
                  if (transds.keys.contains("DELIVERY_TYPE") && x.getAs("DELIVERY_TYPE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_TYPE"))) {
                    st.setString(38, x.getAs("DELIVERY_TYPE").toString())
                  } else {
                    st.setString(38, null)
                  }
                  if (transds.keys.contains("MAKE_GOOD_QUANTITY") && x.getAs("MAKE_GOOD_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(39, x.getAs("MAKE_GOOD_QUANTITY"))
                    } else {
                      st.setString(39, x.getAs("MAKE_GOOD_QUANTITY"))
                    }
                  } else {
                    st.setString(39, null)
                  }
                  if (transds.keys.contains("BONUS_QUANTITY") && x.getAs("BONUS_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(40, x.getAs("BONUS_QUANTITY"))
                    } else {
                      st.setString(40, x.getAs("BONUS_QUANTITY"))
                    }
                  } else {
                    st.setString(40, null)
                  }
                  if (transds.keys.contains("REPORT_DATE") && x.getAs("REPORT_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(41, x.getAs("REPORT_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("REPORT_DATE"))))
                      st.setDate(41, d1)
                    }
                  } else {
                    st.setDate(41, null)
                  }
                  if (transds.keys.contains("DELIVERY_DATE_TO") && x.getAs("DELIVERY_DATE_TO") != null) {
                    if (isBatch) {
                      st.setTimestamp(42, x.getAs("DELIVERY_DATE_TO"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_TO"))))
                      st.setDate(42, d1)
                    }
                  } else {
                    st.setDate(42, null)
                  }
                  if (transds.keys.contains("LEGACY_FROM_DATE") && x.getAs("LEGACY_FROM_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(43, x.getAs("LEGACY_FROM_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_FROM_DATE"))))
                      st.setDate(43, d1)
                    }
                  } else {
                    st.setDate(43, null)
                  }
                  if (transds.keys.contains("LEGACY_TO_DATE") && x.getAs("LEGACY_TO_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(44, x.getAs("LEGACY_TO_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_TO_DATE"))))
                      st.setDate(44, d1)
                    }
                  } else {
                    st.setDate(44, null)
                  }
                  if (x.getAs("ORDER_ID") != null) {
                    st.setBigDecimal(45, x.getAs("ORDER_ID"))
                  } else {
                    st.setString(45, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE1") && x.getAs("PRICING_ATTRIBUTE1") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE1"))) {
                    st.setString(46, x.getAs("PRICING_ATTRIBUTE1").toString())
                  } else {
                    st.setString(46, null)
                  }
                  if (transds.keys.contains("OVERAGE") && x.getAs("OVERAGE") != null) {
                    if (isBatch) {
                      st.setBigDecimal(47, x.getAs("OVERAGE"))
                    } else {
                      st.setDouble(47, x.getAs("OVERAGE"))
                    }
                  } else {
                    st.setString(47, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE2") && x.getAs("PRICING_ATTRIBUTE2") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE2"))) {
                    st.setString(48, x.getAs("PRICING_ATTRIBUTE2").toString())
                  } else {
                    st.setString(48, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE3") && x.getAs("PRICING_ATTRIBUTE3") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE3"))) {
                    st.setString(49, x.getAs("PRICING_ATTRIBUTE3").toString())
                  } else {
                    st.setString(49, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE4") && x.getAs("PRICING_ATTRIBUTE4") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE4"))) {
                    st.setString(50, x.getAs("PRICING_ATTRIBUTE4").toString())
                  } else {
                    st.setString(50, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE5") && x.getAs("PRICING_ATTRIBUTE5") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE5"))) {
                    st.setString(51, x.getAs("PRICING_ATTRIBUTE5").toString())
                  } else {
                    st.setString(51, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE6") && x.getAs("PRICING_ATTRIBUTE6") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE6"))) {
                    st.setString(52, x.getAs("PRICING_ATTRIBUTE6").toString())
                  } else {
                    st.setString(52, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE7") && x.getAs("PRICING_ATTRIBUTE7") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE7"))) {
                    st.setString(53, x.getAs("PRICING_ATTRIBUTE7").toString())
                  } else {
                    st.setString(53, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE8") && x.getAs("PRICING_ATTRIBUTE8") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE8"))) {
                    st.setString(54, x.getAs("PRICING_ATTRIBUTE8").toString())
                  } else {
                    st.setString(54, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE9") && x.getAs("PRICING_ATTRIBUTE9") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE9"))) {
                    st.setString(55, x.getAs("PRICING_ATTRIBUTE9").toString())
                  } else {
                    st.setString(55, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE10") && x.getAs("PRICING_ATTRIBUTE10") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE10"))) {
                    st.setString(56, x.getAs("PRICING_ATTRIBUTE10").toString())
                  } else {
                    st.setString(56, null)
                  }
                  if (transds.keys.contains("TRACKING_OPTIONS") && x.getAs("TRACKING_OPTIONS") != null && !"".equalsIgnoreCase(x.getAs("TRACKING_OPTIONS"))) {
                    st.setString(57, x.getAs("TRACKING_OPTIONS").toString())
                  } else {
                    st.setString(57, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE11") && x.getAs("PRICING_ATTRIBUTE11") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE11"))) {
                    st.setString(58, x.getAs("PRICING_ATTRIBUTE11").toString())
                  } else {
                    st.setString(58, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE12") && x.getAs("PRICING_ATTRIBUTE12") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE12"))) {
                    st.setString(59, x.getAs("PRICING_ATTRIBUTE12").toString())
                  } else {
                    st.setString(59, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE13") && x.getAs("PRICING_ATTRIBUTE13") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE13"))) {
                    st.setString(60, x.getAs("PRICING_ATTRIBUTE13").toString())
                  } else {
                    st.setString(60, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE14") && x.getAs("PRICING_ATTRIBUTE14") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE14"))) {
                    st.setString(61, x.getAs("PRICING_ATTRIBUTE14").toString())
                  } else {
                    st.setString(61, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE15") && x.getAs("PRICING_ATTRIBUTE15") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE15"))) {
                    st.setString(62, x.getAs("PRICING_ATTRIBUTE15").toString())
                  } else {
                    st.setString(62, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE16") && x.getAs("PRICING_ATTRIBUTE16") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE16"))) {
                    st.setString(63, x.getAs("PRICING_ATTRIBUTE16").toString())
                  } else {
                    st.setString(63, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE17") && x.getAs("PRICING_ATTRIBUTE17") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE17"))) {
                    st.setString(64, x.getAs("PRICING_ATTRIBUTE17").toString())
                  } else {
                    st.setString(64, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE18") && x.getAs("PRICING_ATTRIBUTE18") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE18"))) {
                    st.setString(65, x.getAs("PRICING_ATTRIBUTE18").toString())
                  } else {
                    st.setString(65, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE19") && x.getAs("PRICING_ATTRIBUTE19") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE19"))) {
                    st.setString(66, x.getAs("PRICING_ATTRIBUTE19").toString())
                  } else {
                    st.setString(66, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE20") && x.getAs("PRICING_ATTRIBUTE20") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE20"))) {
                    st.setString(67, x.getAs("PRICING_ATTRIBUTE20").toString())
                  } else {
                    st.setString(67, null)
                  }
                  if (colds.contains("PRICE")) {
                    if (transds.keys.contains("PRICE") && x.getAs("PRICE") != null) {
                      if (isBatch) {
                        st.setBigDecimal(68, x.getAs("PRICE"))
                      } else {
                        st.setString(68, x.getAs("PRICE").toString())
                      }
                    } else {
                      st.setString(68, null)
                    }
                  } else {
                    st.setString(68, null)
                  }
                  if (transds.keys.contains("DELIVERY_PRICE") && x.getAs("DELIVERY_PRICE") != null) {
                    if (isBatch) {
                      st.setBigDecimal(69, x.getAs("DELIVERY_PRICE"))
                    } else {
                      st.setString(69, x.getAs("DELIVERY_PRICE").toString())
                    }
                  } else if (standardPricing == "Y") {
                    st.setBigDecimal(69, x.getAs("DELIVERY_PRICE"))
                  } else {
                    st.setString(69, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE21") && x.getAs("PRICING_ATTRIBUTE21") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE21"))) {
                    st.setString(70, x.getAs("PRICING_ATTRIBUTE21").toString())
                  } else {
                    st.setString(70, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE22") && x.getAs("PRICING_ATTRIBUTE22") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE22"))) {
                    st.setString(71, x.getAs("PRICING_ATTRIBUTE22").toString())
                  } else {
                    st.setString(71, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE23") && x.getAs("PRICING_ATTRIBUTE23") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE23"))) {
                    st.setString(72, x.getAs("PRICING_ATTRIBUTE23").toString())
                  } else {
                    st.setString(72, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE24") && x.getAs("PRICING_ATTRIBUTE24") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE24"))) {
                    st.setString(73, x.getAs("PRICING_ATTRIBUTE24").toString())
                  } else {
                    st.setString(73, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE25") && x.getAs("PRICING_ATTRIBUTE25") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE25"))) {
                    st.setString(74, x.getAs("PRICING_ATTRIBUTE25").toString())
                  } else {
                    st.setString(74, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE26") && x.getAs("PRICING_ATTRIBUTE26") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE26"))) {
                    st.setString(75, x.getAs("PRICING_ATTRIBUTE26").toString())
                  } else {
                    st.setString(75, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE27") && x.getAs("PRICING_ATTRIBUTE27") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE27"))) {
                    st.setString(76, x.getAs("PRICING_ATTRIBUTE27").toString())
                  } else {
                    st.setString(76, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE28") && x.getAs("PRICING_ATTRIBUTE28") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE28"))) {
                    st.setString(77, x.getAs("PRICING_ATTRIBUTE28").toString())
                  } else {
                    st.setString(77, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE29") && x.getAs("PRICING_ATTRIBUTE29") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE29"))) {
                    st.setString(78, x.getAs("PRICING_ATTRIBUTE29").toString())
                  } else {
                    st.setString(78, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE30") && x.getAs("PRICING_ATTRIBUTE30") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE30"))) {
                    st.setString(79, x.getAs("PRICING_ATTRIBUTE30").toString())
                  } else {
                    st.setString(79, null)
                  }
                  if (transds.keys.contains("LEGAL_ENTITY_ID") && x.getAs("LEGAL_ENTITY_ID") != null && !"".equalsIgnoreCase(x.getAs("LEGAL_ENTITY_ID"))) {
                    st.setDouble(80, x.getAs("LEGAL_ENTITY_ID"))
                  } else {
                    st.setString(80, null)
                  }
                  if (transds.keys.contains("UOM_CODE") && x.getAs("UOM_CODE") != null && !"".equalsIgnoreCase(x.getAs("UOM_CODE"))) {
                    st.setString(81, x.getAs("UOM_CODE").toString())
                  } else {
                    st.setString(81, null)
                  }
                  if (transds.keys.contains("CURRENCY_CODE") && x.getAs("CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("CURRENCY_CODE"))) {
                    st.setString(82, x.getAs("CURRENCY_CODE").toString())
                  } else {
                    st.setString(82, null)
                  }
                  if (transds.keys.contains("COMPONENT") && x.getAs("COMPONENT") != null && !"".equalsIgnoreCase(x.getAs("COMPONENT"))) {
                    st.setString(83, x.getAs("COMPONENT").toString())
                  } else {
                    st.setString(83, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUST_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUST_ORIG_SYS_REF"))) {
                    st.setString(84, x.getAs("SELL_TO_CUST_ORIG_SYS_REF").toString())
                  } else {
                    st.setString(84, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_ORIG_SYS_REF"))) {
                    st.setString(85, x.getAs("SELL_TO_SITE_ORIG_SYS_REF").toString())
                  } else {
                    st.setString(85, null)
                  }
                  if (transds.keys.contains("REQUEST_ID") && x.getAs("REQUEST_ID") != null && !"".equalsIgnoreCase(x.getAs("REQUEST_ID"))) {
                    st.setDouble(86, x.getAs("REQUEST_ID"))
                  } else {
                    st.setString(86, null)
                  }
                  if (transds.keys.contains("FIN_APP_ORG_ID") && x.getAs("FIN_APP_ORG_ID") != null) {
                    if (isBatch) {
                      st.setBigDecimal(87, x.getAs("FIN_APP_ORG_ID"))
                    } else {
                      st.setString(87, x.getAs("FIN_APP_ORG_ID"))
                    }
                  } else {
                    st.setString(87, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_NUMBER"))) {
                    st.setString(88, x.getAs("SELL_TO_SITE_NUMBER").toString())
                  } else {
                    st.setString(88, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUSTOMER_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUSTOMER_NUMBER"))) {
                    st.setString(89, x.getAs("SELL_TO_CUSTOMER_NUMBER").toString())
                  } else {
                    st.setString(89, null)
                  }
                  if (standardPricing == "Y") {
                    st.setString(90, x.getAs("PRICING_RULE_ID"))
                  } else {
                  st.setString(90, null)
                  }
                  st.setString(91, null)
                  if (transds.keys.contains("BILL_AMOUNT") && x.getAs("BILL_AMOUNT") != null) {
                    if (isBatch) {
                      st.setBigDecimal(92, x.getAs("BILL_AMOUNT"))
                    } else {
                      st.setString(92, x.getAs("BILL_AMOUNT").toString())
                    }
                  }else if (!(transds.keys.contains("BILL_AMOUNT")) && x.getAs("BILL_AMOUNT") != null) {
                    st.setBigDecimal(92, x.getAs("BILL_AMOUNT"))
                  } else {
                    st.setString(92, null)
                  }
                  if (transds.keys.contains("PAYABLE_AMT") && x.getAs("PAYABLE_AMT") != null) {
                    if (isBatch) {
                      st.setBigDecimal(93, x.getAs("PAYABLE_AMT"))
                    } else {
                      st.setString(93, x.getAs("PAYABLE_AMT").toString())
                    }
                  } else if (!(transds.keys.contains("PAYABLE_AMT")) && x.getAs("PAYABLE_AMT") != null) {
                    st.setBigDecimal(93, x.getAs("PAYABLE_AMT"))
                  } else {
                    st.setString(93, null)
                  }
                  st.setString(94, null)
                  if (cols.contains("PRICED_QUANTITY") && x.getAs("PRICED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(95, x.getAs("PRICED_QUANTITY"))
                    } else {
                      st.setString(95, x.getAs("PRICED_QUANTITY"))
                    }
                  } else {
                    st.setString(95, null)
                  }
                  if (cols.contains("PRICED_DATE") && x.getAs("PRICED_DATE") != null) {
                    st.setDate(96, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("PRICED_DATE")))))
                  } else {
                    st.setString(96, null)
                  }
                  st.setString(97, null)
                  if (cols.contains("PRICE_OVERRIDE") && x.getAs("PRICE_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("PRICE_OVERRIDE"))) {
                    st.setString(98, x.getAs("PRICE_OVERRIDE"))
                  } else {
                    st.setString(98, null)
                  }
                  st.setString(99, lit(jobConcReqId).toString())
                  if (transds.keys.contains("PAYMENT_INVOICE_NUMBER") && x.getAs("PAYMENT_INVOICE_NUMBER") != null
                    && !"".equalsIgnoreCase(x.getAs("PAYMENT_INVOICE_NUMBER"))
                    && !"SELL".equalsIgnoreCase(x.getAs("INTENT"))) {
                    st.setString(100, x.getAs("PAYMENT_INVOICE_NUMBER").toString())
                  } else {
                    st.setString(100, null)
                  }
                  if (transds.keys.contains("VENDOR_SITE_CODE") && x.getAs("SUPPLIER_SITE_ID") != null && !"".equalsIgnoreCase(x.getAs("SUPPLIER_SITE_ID").toString())) {
                    st.setString(101, x.getAs("SUPPLIER_SITE_ID").toString())
                  } else {
                    st.setString(101, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_N") && x.getAs("ATTRIBUTE6_N") != null) {
                    st.setString(102, x.getAs("ATTRIBUTE6_N").toString())
                  } else {
                    st.setString(102, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_N") && x.getAs("ATTRIBUTE7_N") != null) {
                    st.setString(103, x.getAs("ATTRIBUTE7_N").toString())
                  } else {
                    st.setString(103, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_N") && x.getAs("ATTRIBUTE8_N") != null) {
                    st.setString(104, x.getAs("ATTRIBUTE8_N").toString())
                  } else {
                    st.setString(104, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_N") && x.getAs("ATTRIBUTE9_N") != null) {
                    st.setString(105, x.getAs("ATTRIBUTE9_N").toString())
                  } else {
                    st.setString(105, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_N") && x.getAs("ATTRIBUTE10_N") != null) {
                    st.setString(106, x.getAs("ATTRIBUTE10_N").toString())
                  } else {
                    st.setString(106, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(107, x.getAs("ATTRIBUTE6_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                      st.setDate(107, d1)
                    }
                  } else {
                    st.setDate(107, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_D") && x.getAs("ATTRIBUTE7_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(108, x.getAs("ATTRIBUTE7_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE7_D"))))
                      st.setDate(108, d1)
                    }
                  } else {
                    st.setDate(108, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_D") && x.getAs("ATTRIBUTE8_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(109, x.getAs("ATTRIBUTE8_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE8_D"))))
                      st.setDate(109, d1)
                    }
                  } else {
                    st.setDate(109, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_D") && x.getAs("ATTRIBUTE9_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(110, x.getAs("ATTRIBUTE9_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE9_D"))))
                      st.setDate(110, d1)
                    }
                  } else {
                    st.setDate(110, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_D") && x.getAs("ATTRIBUTE10_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(111, x.getAs("ATTRIBUTE10_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE10_D"))))
                      st.setDate(111, d1)
                    }
                  } else {
                    st.setDate(111, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE16_V") && x.getAs("ATTRIBUTE16_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE16_V"))) {
                    st.setString(112, x.getAs("ATTRIBUTE16_V").toString())
                  } else {
                    st.setString(112, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE17_V") && x.getAs("ATTRIBUTE17_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE17_V"))) {
                    st.setString(113, x.getAs("ATTRIBUTE17_V").toString())
                  } else {
                    st.setString(113, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE18_V") && x.getAs("ATTRIBUTE18_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE18_V"))) {
                    st.setString(114, x.getAs("ATTRIBUTE18_V").toString())
                  } else {
                    st.setString(114, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE19_V") && x.getAs("ATTRIBUTE19_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE19_V"))) {
                    st.setString(115, x.getAs("ATTRIBUTE19_V").toString())
                  } else {
                    st.setString(115, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE20_V") && x.getAs("ATTRIBUTE20_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE20_V"))) {
                    st.setString(116, x.getAs("ATTRIBUTE20_V").toString())
                  } else {
                    st.setString(116, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE21_V") && x.getAs("ATTRIBUTE21_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE21_V"))) {
                    st.setString(117, x.getAs("ATTRIBUTE21_V").toString())
                  } else {
                    st.setString(117, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE22_V") && x.getAs("ATTRIBUTE22_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE22_V"))) {
                    st.setString(118, x.getAs("ATTRIBUTE22_V").toString())
                  } else {
                    st.setString(118, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE23_V") && x.getAs("ATTRIBUTE23_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE23_V"))) {
                    st.setString(119, x.getAs("ATTRIBUTE23_V").toString())
                  } else {
                    st.setString(119, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE24_V") && x.getAs("ATTRIBUTE24_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE24_V"))) {
                    st.setString(120, x.getAs("ATTRIBUTE24_V").toString())
                  } else {
                    st.setString(120, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE25_V") && x.getAs("ATTRIBUTE25_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE25_V"))) {
                    st.setString(121, x.getAs("ATTRIBUTE25_V").toString())
                  } else {
                    st.setString(121, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE26_V") && x.getAs("ATTRIBUTE26_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE26_V"))) {
                    st.setString(122, x.getAs("ATTRIBUTE26_V").toString())
                  } else {
                    st.setString(122, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE27_V") && x.getAs("ATTRIBUTE27_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE27_V"))) {
                    st.setString(123, x.getAs("ATTRIBUTE27_V").toString())
                  } else {
                    st.setString(123, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE28_V") && x.getAs("ATTRIBUTE28_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE28_V"))) {
                    st.setString(124, x.getAs("ATTRIBUTE28_V").toString())
                  } else {
                    st.setString(124, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE29_V") && x.getAs("ATTRIBUTE29_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE29_V"))) {
                    st.setString(125, x.getAs("ATTRIBUTE29_V").toString())
                  } else {
                    st.setString(125, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE30_V") && x.getAs("ATTRIBUTE30_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE30_V"))) {
                    st.setString(126, x.getAs("ATTRIBUTE30_V").toString())
                  } else {
                    st.setString(126, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE31_V") && x.getAs("ATTRIBUTE31_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE31_V"))) {
                    st.setString(127, x.getAs("ATTRIBUTE31_V").toString())
                  } else {
                    st.setString(127, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE32_V") && x.getAs("ATTRIBUTE32_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE32_V"))) {
                    st.setString(128, x.getAs("ATTRIBUTE32_V").toString())
                  } else {
                    st.setString(128, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE33_V") && x.getAs("ATTRIBUTE33_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE33_V"))) {
                    st.setString(129, x.getAs("ATTRIBUTE33_V").toString())
                  } else {
                    st.setString(129, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE34_V") && x.getAs("ATTRIBUTE34_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE34_V"))) {
                    st.setString(130, x.getAs("ATTRIBUTE34_V").toString())
                  } else {
                    st.setString(130, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE35_V") && x.getAs("ATTRIBUTE35_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE35_V"))) {
                    st.setString(131, x.getAs("ATTRIBUTE35_V").toString())
                  } else {
                    st.setString(131, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE36_V") && x.getAs("ATTRIBUTE36_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE36_V"))) {
                    st.setString(132, x.getAs("ATTRIBUTE36_V").toString())
                  } else {
                    st.setString(132, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE37_V") && x.getAs("ATTRIBUTE37_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE37_V"))) {
                    st.setString(133, x.getAs("ATTRIBUTE37_V").toString())
                  } else {
                    st.setString(133, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE38_V") && x.getAs("ATTRIBUTE38_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE38_V"))) {
                    st.setString(134, x.getAs("ATTRIBUTE38_V").toString())
                  } else {
                    st.setString(134, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE39_V") && x.getAs("ATTRIBUTE39_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE39_V"))) {
                    st.setString(135, x.getAs("ATTRIBUTE39_V").toString())
                  } else {
                    st.setString(135, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE40_V") && x.getAs("ATTRIBUTE40_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE40_V"))) {
                    st.setString(136, x.getAs("ATTRIBUTE40_V").toString())
                  } else {
                    st.setString(136, null)
                  }
                  val deliver_status = if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                    x.getAs("DELIVERY_STATUS")
                  } else {
                    "DRAFT".toString
                  }
                  if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                    st.setString(137, x.getAs("DELIVERY_STATUS"))
                  } else {
                    st.setString(137, "DRAFT")
                  }
                  if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                    st.setString(138, sourceds.getOrElse(x.getAs("SOURCE"), null))
                  } else {
                    st.setString(138, null)
                  }
                  st.setString(139, null)
                  if (!"SELL".equalsIgnoreCase(x.getAs("INTENT")) && (x.getAs("PRICE_OVERRIDE") == "Y" || x.getAs("COST_OVERRIDE") == "Y")
                    && (transds.keys.contains("PAYABLE_AMT") && x.getAs("PAYABLE_AMT") != null)) {
                    st.setString(140, "COSTED")
                  } else if (!"SELL".equalsIgnoreCase(x.getAs("INTENT"))
                    && (transds.keys.contains("PAYMENT_STATUS") && x.getAs("PAYMENT_STATUS") != null && !"".equalsIgnoreCase(x.getAs("PAYMENT_STATUS")))) {
                    st.setString(140, x.getAs("PAYMENT_STATUS"))
                  } else if (!"SELL".equalsIgnoreCase(x.getAs("INTENT"))) {
                    st.setString(140, "DRAFT")
                  } else {
                    st.setString(140, null)
                  }
                  if (cols.contains("COSTED_DATE") && x.getAs("COSTED_DATE") != null) {
                    st.setDate(141, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("COSTED_DATE")))))
                  } else {
                    st.setString(141, null)
                  }
                  if (transds.keys.contains("CREATIVE_IDENTIFIER") && x.getAs("CREATIVE_IDENTIFIER") != null) {
                    if (isBatch) {
                      st.setBigDecimal(142, x.getAs("CREATIVE_IDENTIFIER"))
                    } else {
                      st.setString(142, x.getAs("CREATIVE_IDENTIFIER"))
                    }
                  } else {
                    st.setString(142, null)
                  }
                  if (transds.keys.contains("CREATIVE_NAME") && x.getAs("CREATIVE_NAME") != null && !"".equalsIgnoreCase(x.getAs("CREATIVE_NAME"))) {
                    st.setString(143, x.getAs("CREATIVE_NAME"))
                  } else {
                    st.setString(143, null)
                  }
                  if (transds.keys.contains("ADVERTISER") && x.getAs("ADVERTISER") != null && !"".equalsIgnoreCase(x.getAs("ADVERTISER"))) {
                    st.setString(144, x.getAs("ADVERTISER"))
                  } else {
                    st.setString(144, null)
                  }
                  if (transds.keys.contains("CAMPAIGN_NAME") && x.getAs("CAMPAIGN_NAME") != null && !"".equalsIgnoreCase(x.getAs("CAMPAIGN_NAME"))) {
                    st.setString(145, x.getAs("CAMPAIGN_NAME"))
                  } else {
                    st.setString(145, null)
                  }
                  if (transds.keys.contains("CAMPAIGN_IDENTIFIER") && x.getAs("CAMPAIGN_IDENTIFIER") != null) {
                    if (isBatch) {
                      st.setBigDecimal(146, x.getAs("CAMPAIGN_IDENTIFIER"))
                    } else {
                      st.setString(146, x.getAs("CAMPAIGN_IDENTIFIER"))
                    }
                  } else {
                    st.setString(146, null)
                  }
                  if (transds.keys.contains("PAY_BU_NAME") && x.getAs("PAY_BU_ID") != null && !"".equalsIgnoreCase(x.getAs("PAY_BU_ID").toString())) {
                    st.setString(147, x.getAs("PAY_BU_ID").toString())
                  } else {
                    st.setString(147, null)
                  }
                  if (transds.keys.contains("PAY_CURRENCY") && x.getAs("PAY_CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("PAY_CURRENCY_CODE").toString())) {
                    st.setString(148, x.getAs("PAY_CURRENCY_CODE").toString())
                  } else {
                    st.setString(148, null)
                  }
                  if (cols.contains("COST_OVERRIDE") && x.getAs("COST_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("COST_OVERRIDE").toString())) {
                    st.setString(149, x.getAs("COST_OVERRIDE").toString())
                  } else {
                    st.setString(149, null)
                  }
                  if (cols.contains("USER_PRICED_FLAG") && x.getAs("USER_PRICED_FLAG") != null) {
                  st.setString(150, x.getAs("USER_PRICED_FLAG").toString())
                  } else {
                    st.setString(150, null)
                  }
                  st.setString(151, x.getAs("USER_COSTED_FLAG").toString())
                  st.setString(152, x.getAs("BATCH_NUMBER").toString())
                  if (cols.contains("HIERARCHY_ATTRIBUTE1") && x.getAs("HIERARCHY_ATTRIBUTE1") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE1"))) {
                    st.setString(153, x.getAs("HIERARCHY_ATTRIBUTE1"))
                  } else {
                    st.setString(153, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE1_V") && x.getAs("HIERARCHY_ATTRIBUTE1_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE1_V"))) {
                    st.setString(154, x.getAs("HIERARCHY_ATTRIBUTE1_V"))
                  } else {
                    st.setString(154, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE2") && x.getAs("HIERARCHY_ATTRIBUTE2") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE2"))) {
                    st.setString(155, x.getAs("HIERARCHY_ATTRIBUTE2"))
                  } else {
                    st.setString(155, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE2_V") && x.getAs("HIERARCHY_ATTRIBUTE2_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE2_V"))) {
                    st.setString(156, x.getAs("HIERARCHY_ATTRIBUTE2_V"))
                  } else {
                    st.setString(156, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE3") && x.getAs("HIERARCHY_ATTRIBUTE3") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE3"))) {
                    st.setString(157, x.getAs("HIERARCHY_ATTRIBUTE3"))
                  } else {
                    st.setString(157, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE3_V") && x.getAs("HIERARCHY_ATTRIBUTE3_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE3_V"))) {
                    st.setString(158, x.getAs("HIERARCHY_ATTRIBUTE3_V"))
                  } else {
                    st.setString(158, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE4") && x.getAs("HIERARCHY_ATTRIBUTE4") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE4"))) {
                    st.setString(159, x.getAs("HIERARCHY_ATTRIBUTE4"))
                  } else {
                    st.setString(159, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE4_V") && x.getAs("HIERARCHY_ATTRIBUTE4_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE4_V"))) {
                    st.setString(160, x.getAs("HIERARCHY_ATTRIBUTE4_V"))
                  } else {
                    st.setString(160, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE5") && x.getAs("HIERARCHY_ATTRIBUTE5") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE5"))) {
                    st.setString(161, x.getAs("HIERARCHY_ATTRIBUTE5"))
                  } else {
                    st.setString(161, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE5_V") && x.getAs("HIERARCHY_ATTRIBUTE5_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE5_V"))) {
                    st.setString(162, x.getAs("HIERARCHY_ATTRIBUTE5_V"))
                  } else {
                    st.setString(162, null)
                  }
                  if (transds.keys.contains("SUPPLIER") && x.getAs("SUPPLIER_ID") != null && !"".equalsIgnoreCase(x.getAs("SUPPLIER_ID").toString())) {
                    st.setString(163, x.getAs("SUPPLIER_ID").toString())
                  } else {
                    st.setString(163, null)
                  }
                  if (cols.contains("ASSET_SERIAL_NUMBER") && x.getAs("ASSET_SERIAL_NUMBER") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_SERIAL_NUMBER"))) {
                    st.setString(164, x.getAs("ASSET_SERIAL_NUMBER"))
                  } else {
                    st.setString(164, null)
                  }
                  if (cols.contains("ASSET_TXN_NO") && x.getAs("ASSET_TXN_NO") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_TXN_NO"))) {
                    st.setString(165, x.getAs("ASSET_TXN_NO"))
                  } else {
                    st.setString(165, null)
                  }
                  if (cols.contains("ASSET_BOOKING_REF_NO") && x.getAs("ASSET_BOOKING_REF_NO") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_BOOKING_REF_NO"))) {
                    st.setString(166, x.getAs("ASSET_BOOKING_REF_NO"))
                  } else {
                    st.setString(166, null)
                  }
                  if (cols.contains("ASSET_ASSET_TYPE") && x.getAs("ASSET_ASSET_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_ASSET_TYPE"))) {
                    st.setString(167, x.getAs("ASSET_ASSET_TYPE"))
                  } else {
                    st.setString(167, null)
                  }
                  if (transds.keys.contains("ASSET_START_DATE") && x.getAs("ASSET_START_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(168, x.getAs("ASSET_START_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_START_DATE"))))
                      st.setDate(168, d1)
                    }
                  } else {
                    st.setDate(168, null)
                  }
                  if (transds.keys.contains("ASSET_END_DATE") && x.getAs("ASSET_END_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(169, x.getAs("ASSET_END_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_END_DATE"))))
                      st.setDate(169, d1)
                    }
                  } else {
                    st.setDate(169, null)
                  }
                  if (cols.contains("ASSET_CHKOUT_LOCATION") && x.getAs("ASSET_CHKOUT_LOCATION") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_CHKOUT_LOCATION"))) {
                    st.setString(170, x.getAs("ASSET_CHKOUT_LOCATION"))
                  } else {
                    st.setString(170, null)
                  }
                  if (revEventFlag == "Y") {
                    st.setString(171, "Y")
                  } else {
                    st.setString(171, "N")
                  }
                  if (cols.contains("ASSET_NUMBER") && x.getAs("ASSET_NUMBER") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_NUMBER"))) {
                    st.setString(172, x.getAs("ASSET_NUMBER"))
                  } else {
                    st.setString(172, null)
                  }
                  if (cols.contains("COST_LINE_TYPE") && x.getAs("COST_LINE_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_LINE_TYPE"))) {
                    st.setString(173, costLineTypeds(x.getAs("COST_LINE_TYPE")))

                  }
                  else {
                      st.setString(173, "ACTUALS")
                    }

                  if (cols.contains("COST_COMPONENT_NAME") && x.getAs("COST_COMPONENT_NAME") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_COMPONENT_NAME"))) {
                    st.setString(174, x.getAs("COST_COMPONENT_NAME"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(174, defaultCC.toString())
                    } else {
                      st.setString(174, null)
                    }
                  }
                  if (cols.contains("EXCHANGE_RATE") && x.getAs("EXCHANGE_RATE") != null &&
                    !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE"))) {
                    st.setString(175, x.getAs("EXCHANGE_RATE"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(175, "1")
                    } else {
                      st.setString(175, null)
                    }
                  }
                  if (cols.contains("COST_REFRESH_FLAG") && x.getAs("COST_REFRESH_FLAG") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_REFRESH_FLAG"))) {
                    st.setString(176, x.getAs("COST_REFRESH_FLAG"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(176, "Y")
                    } else {
                      st.setString(176, null)
                    }
                  }
                  if (cols.contains("COST_TRANS_CURRENCY_CODE") && x.getAs("COST_TRANS_CURRENCY_CODE") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_TRANS_CURRENCY_CODE"))) {
                    st.setString(177, x.getAs("COST_TRANS_CURRENCY_CODE"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(177, "USD")
                    } else {
                      st.setString(177, null)
                    }
                  }
                  if (cols.contains("EXCHANGE_RATE_DATE") && x.getAs("EXCHANGE_RATE_DATE") != null &&
                    !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE_DATE"))) {
                    if (isBatch) {
                      st.setTimestamp(178, x.getAs("EXCHANGE_RATE_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("EXCHANGE_RATE_DATE"))))
                      st.setDate(178, d1)
                    }
                  }
                  else {
                    if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                      if (isBatch) {
                        st.setTimestamp(178, x.getAs("ATTRIBUTE6_D"))
                      } else {
                        var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                        st.setDate(178, d1)
                      }
                    } else {
                      if (costMgtFlag == "Yes") {
                        if (isBatch) {
                          st.setTimestamp(178, x.getAs("DELIVERY_DATE_FROM"))
                        } else {
                          var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                          st.setDate(178, d1)
                        }
                      } else {
                        st.setString(178, null)
                      }
                    }
                  }
                  if (cols.contains("REVENUE_LINE_TYPE") && x.getAs("REVENUE_LINE_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("REVENUE_LINE_TYPE"))) {
                    st.setString(179, costLineTypeds(x.getAs("REVENUE_LINE_TYPE")))

                  } else if (revAccrFlag == "N") {
                      st.setString(179, "ACTUALS")
                    } else if (revAccrFlag == "Y" && (deliver_status == "DRAFT" || deliver_status =="PENDING"))  {
                    st.setString(179, "ACCRUALS")
                  }
                  else {
                      st.setString(179, null)
                    }

                  st.setBigDecimal(180, x.getAs("ADJ_DELIVERY_ID"))
                  //println("update record no:  " + j)
                  st.addBatch();
                  j = j + 1
                }
                st.executeBatch()
                dbc.commit()
                i = i + 1
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Stack Trace: " + ex.printStackTrace())
              //println("Exception String: " + ex.toString())
              jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
              jobStatus = false
            }
          }
          val updateAllValidDFcount = updateAllValidDF.count
          println("updateAllValidDFcount : " + updateAllValidDFcount)

          if(updateAllValidDFcount > 0){
            println("Inserting tcv refresh flag")
          val distLines = updateAllValidDF.select("LINE_ID").distinct()
          val lineUpdQry: String = """update adorb.order_lines_all set TCV_REFRESH_FLAG = 'Y',last_update_date = sysdate where line_id = ?"""
          try {
            distLines.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(lineUpdQry)
              var i = 0
              var j = 1
              batch.grouped(5000).foreach { session =>
                session.foreach { x =>
                  st.setBigDecimal(1, x.getAs("LINE_ID"))
                  st.addBatch();
                  j = j + 1
                }
                st.executeBatch()
                dbc.commit()
                i = i + 1
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Stack Trace: " + ex.printStackTrace())
              //println("Exception String: " + ex.toString())
              jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
              jobStatus = false
            }
          }
}
          var delDeliveriesDF = updateAllValidDF.select("ADJ_DELIVERY_ID").distinct()
          delDeliveriesDF.cache()
          println("delete the deliveries " + Calendar.getInstance().getTime())
          // delDeliveriesDF.show(20, false)
          var delDelQry: String =
            """delete from pr_del_adjustment_details WHERE DELIVERY_ID = ?""";
          try {
            delDeliveriesDF.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(delDelQry)
              var i = 0
              var j = 1
              batch.grouped(5000).foreach { session =>
                session.foreach { x =>
                  st.setBigDecimal(1, x.getAs("ADJ_DELIVERY_ID"))
                  st.addBatch();
                  j = j + 1
                }
                st.executeBatch()
                dbc.commit()
                i = i + 1
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Stack Trace: " + ex.printStackTrace())
              //println("Exception String: " + ex.toString())
              jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
              jobStatus = false
            }
          }

          // update line status to REFRESH
          println(s"Updating Order Lines " + Calendar.getInstance().getTime())

          val lineRefreshDF1 = lineRefreshDF.select("LINE_ID")
            .withColumn("REQUEST_ID", lit(jobConcReqId))
            .distinct()

          println("Inserting into DEL_ORD_LINE_UPD_TMP Temp")

          lineRefreshDF1.repartition(5).write.mode(SaveMode.Append).jdbc(dbHost, "adorb.DEL_ORD_LINE_UPD_TMP", conn.value)

          val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
          val statement = dbc.prepareCall(s"""select asset_utility_pkg.db_del_line_updation('$jobConcReqId')  FROM DUAL""")

          var response_status = statement.executeQuery()
          var return_message: String = ""

          while (response_status.next()) {
            return_message = response_status.getString(1)
          }
          if (return_message != "SUCESS") {
            println("Program is errrored Out")
          }
        }
        // end update line status to REFRESH
        println("Step 19 " + Calendar.getInstance().getTime())
        insertValidDF = insertValidDF.repartition(16)
        //insertValidDF.show(false)
        insertValidDF.cache()

        val insertValidDFcount = insertValidDF.count
        println("insertValidDFcount : " + insertValidDFcount)
        println("add new records ")
        //insertValidDF.show()
        var insertQry: String =
          """insert into ORDER_DELIVERIES_ALL (DELIVERY_ID,LINE_ID,SOURCE,DELIVERED_QUANTITY,CLICKED_QUANTITY,DELIVERY_DATE_FROM,DELIVERY_REFERENCE,COST,DELIVERY_STATUS,CREATION_DATE,
                              CREATED_BY,LAST_UPDATE_DATE,LAST_UPDATED_BY,ORG_ID,TENANT_ID,ATTRIBUTE_CONTEXT,ATTRIBUTE1_D,
                              ATTRIBUTE2_D,ATTRIBUTE3_D,ATTRIBUTE4_D,ATTRIBUTE5_D,ATTRIBUTE1_N,ATTRIBUTE2_N,ATTRIBUTE3_N,ATTRIBUTE4_N,
                              ATTRIBUTE5_N,ATTRIBUTE1_V,ATTRIBUTE2_V,ATTRIBUTE3_V,ATTRIBUTE4_V,ATTRIBUTE5_V,ATTRIBUTE6_V,ATTRIBUTE7_V,
                              ATTRIBUTE8_V,ATTRIBUTE9_V,ATTRIBUTE10_V,ATTRIBUTE11_V,ATTRIBUTE12_V,ATTRIBUTE13_V,ATTRIBUTE14_V,ATTRIBUTE15_V,
                              DELIVERY_TYPE,MAKE_GOOD_QUANTITY,BONUS_QUANTITY,REPORT_DATE,DELIVERY_DATE_TO,
                              LEGACY_FROM_DATE,LEGACY_TO_DATE,ORDER_ID,PRICING_ATTRIBUTE1,OVERAGE,PRICING_ATTRIBUTE2,PRICING_ATTRIBUTE3,PRICING_ATTRIBUTE4,PRICING_ATTRIBUTE5,
                              PRICING_ATTRIBUTE6,PRICING_ATTRIBUTE7,PRICING_ATTRIBUTE8,PRICING_ATTRIBUTE9,PRICING_ATTRIBUTE10,
                              TRACKING_OPTIONS,PRICING_ATTRIBUTE11,PRICING_ATTRIBUTE12,
                              PRICING_ATTRIBUTE13,PRICING_ATTRIBUTE14,PRICING_ATTRIBUTE15,PRICING_ATTRIBUTE16,PRICING_ATTRIBUTE17,
                              PRICING_ATTRIBUTE18,PRICING_ATTRIBUTE19,PRICING_ATTRIBUTE20,PRICE,DELIVERY_PRICE,
                              PRICING_ATTRIBUTE21,PRICING_ATTRIBUTE22,PRICING_ATTRIBUTE23,PRICING_ATTRIBUTE24,PRICING_ATTRIBUTE25,
                              PRICING_ATTRIBUTE26,PRICING_ATTRIBUTE27,PRICING_ATTRIBUTE28,PRICING_ATTRIBUTE29,PRICING_ATTRIBUTE30,
                              LEGAL_ENTITY_ID,UOM_CODE,CURRENCY_CODE,COMPONENT,SELL_TO_CUST_ORIG_SYS_REF,SELL_TO_SITE_ORIG_SYS_REF,REQUEST_ID,
                              FIN_APP_ORG_ID,SELL_TO_SITE_NUMBER,SELL_TO_CUSTOMER_NUMBER, ATTRIBUTE6_N, ATTRIBUTE7_N, ATTRIBUTE8_N, ATTRIBUTE9_N,
              							  ATTRIBUTE10_N, ATTRIBUTE6_D, ATTRIBUTE7_D, ATTRIBUTE8_D, ATTRIBUTE9_D, ATTRIBUTE10_D, ATTRIBUTE16_V, ATTRIBUTE17_V,
              							  ATTRIBUTE18_V, ATTRIBUTE19_V, ATTRIBUTE20_V, ATTRIBUTE21_V, ATTRIBUTE22_V, ATTRIBUTE23_V, ATTRIBUTE24_V, ATTRIBUTE25_V,
              							  ATTRIBUTE26_V, ATTRIBUTE27_V, ATTRIBUTE28_V, ATTRIBUTE29_V, ATTRIBUTE30_V, ATTRIBUTE31_V, ATTRIBUTE32_V, ATTRIBUTE33_V,
              							  ATTRIBUTE34_V, ATTRIBUTE35_V, ATTRIBUTE36_V, ATTRIBUTE37_V, ATTRIBUTE38_V, ATTRIBUTE39_V, ATTRIBUTE40_V,
                              BATCH_NUMBER, PAYMENT_INVOICE_NUMBER, PAYMENT_STATUS, SUPPLIER_SITE_ID, SOURCE_ID, CREATIVE_IDENTIFIER, CREATIVE_NAME, ADVERTISER,
                              CAMPAIGN_NAME, CAMPAIGN_IDENTIFIER,PAY_ORG_ID,PAY_CURRENCY,BILL_AMOUNT,PAYABLE_AMT,PRICE_OVERRIDE,COST_OVERRIDE,PRICED_QUANTITY,
                              USER_PRICED_FLAG,USER_COSTED_FLAG,PRICED_DATE,COSTED_DATE,AUDIT_REQ_ID,
                              HIERARCHY_ATTRIBUTE1, HIERARCHY_ATTRIBUTE1_V, HIERARCHY_ATTRIBUTE2, HIERARCHY_ATTRIBUTE2_V,
                              HIERARCHY_ATTRIBUTE3, HIERARCHY_ATTRIBUTE3_V, HIERARCHY_ATTRIBUTE4, HIERARCHY_ATTRIBUTE4_V,
                              HIERARCHY_ATTRIBUTE5, HIERARCHY_ATTRIBUTE5_V, SUPPLIER_ID,ASSET_SERIAL_NUMBER, ASSET_TXN_NO,
                              ASSET_BOOKING_REF_NO, ASSET_ASSET_TYPE, ASSET_START_DATE,ASSET_END_DATE,ASSET_CHKOUT_LOCATION,
                              REV_EVENT_FLAG, ASSET_NUMBER, COST_LINE_TYPE, COST_COMPONENT_NAME,EXCHANGE_RATE, COST_REFRESH_FLAG, COST_TRANS_CURRENCY_CODE, EXCHANGE_RATE_DATE,
                              REVENUE_LINE_TYPE,PRICING_RULE_ID)
                              VALUES (ORD_DELIVERIES_S.NEXTVAL,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
                              ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
                ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,?,?,?,?,?,?,?,?) """;
        if (insertValidDFcount > 0) {
          try {
            insertValidDF.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(insertQry)
              var i = 0
              var j = 1
              val now = Calendar.getInstance().getTime()
              var curFormat = new SimpleDateFormat("yyyy-MM-dd")
              var curFormatWTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
              var dtFormat = new SimpleDateFormat(dateFormat1) //("yyyy-MM-dd")
              batch.grouped(500).foreach { session =>
                session.foreach { x =>
                  var pr = cds.getOrElse(x.getAs("ORDER_CURRENCY_CODE"), "2").toInt
                  st.setBigDecimal(1, x.getAs("LINE_ID"))
                  if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                    st.setString(2, x.getAs("SOURCE"))
                  } else {
                    st.setString(2, null)
                  }
                  if (transds.keys.contains("DELIVERED_QUANTITY") && x.getAs("DELIVERED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(3, x.getAs("DELIVERED_QUANTITY"))
                    } else {
                      st.setString(3, x.getAs("DELIVERED_QUANTITY").toString())
                    }
                  } else {
                    st.setString(3, null)
                  }
                  if (transds.keys.contains("CLICKED_QUANTITY") && x.getAs("CLICKED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(4, x.getAs("CLICKED_QUANTITY"))
                    } else {
                      st.setString(4, x.getAs("CLICKED_QUANTITY").toString())
                    }
                  } else {
                    st.setString(4, null)
                  }
                  if (isBatch) {
                    st.setTimestamp(5, x.getAs("DELIVERY_DATE_FROM"))
                  } else {
                    var fdt = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                    st.setDate(5, fdt)
                  }
                  if (transds.keys.contains("DELIVERY_REFERENCE") && x.getAs("DELIVERY_REFERENCE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_REFERENCE"))) {
                    st.setString(6, x.getAs("DELIVERY_REFERENCE"))
                  } else {
                    st.setString(6, null)
                  }
                  if (transds.keys.contains("COST") && x.getAs("COST") != null) {
                    if (isBatch) {
                      st.setBigDecimal(7, x.getAs("COST"))
                    } else {
                      st.setString(7, x.getAs("COST"))
                    }
                  } else {
                    st.setString(7, null)
                  }
                  val deliver_status = if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                    x.getAs("DELIVERY_STATUS")
                  } else {
                    "DRAFT".toString
                  }
                  if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                    st.setString(8, x.getAs("DELIVERY_STATUS"))
                  } else {
                    st.setString(8, "DRAFT")
                  }
                  val curTime = Calendar.getInstance().getTime()
                  val dt = new java.sql.Timestamp(curTime.getTime())
                  st.setTimestamp(9, dt)
                  st.setString(10, "-1")
                  st.setTimestamp(11, dt)
                  st.setString(12, "-1")
                  st.setBigDecimal(13, x.getAs("ORG_ID"))
                  st.setBigDecimal(14, x.getAs("TENANT_ID"))
                  if (transds.keys.contains("ATTRIBUTE_CONTEXT") && x.getAs("ATTRIBUTE_CONTEXT") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE_CONTEXT"))) {
                    st.setString(15, x.getAs("ATTRIBUTE_CONTEXT"))
                  } else {
                    st.setString(15, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE1_D") && x.getAs("ATTRIBUTE1_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(16, x.getAs("ATTRIBUTE1_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE1_D"))))
                      st.setDate(16, d1)
                    }
                  } else {
                    st.setDate(16, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE2_D") && x.getAs("ATTRIBUTE2_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(17, x.getAs("ATTRIBUTE2_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE2_D"))))
                      st.setDate(17, d1)
                    }
                  } else {
                    st.setDate(17, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_D") && x.getAs("ATTRIBUTE3_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(18, x.getAs("ATTRIBUTE3_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE3_D"))))
                      st.setDate(18, d1)
                    }
                  } else {
                    st.setDate(18, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_D") && x.getAs("ATTRIBUTE4_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(19, x.getAs("ATTRIBUTE4_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE4_D"))))
                      st.setDate(19, d1)
                    }
                  } else {
                    st.setDate(19, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_D") && x.getAs("ATTRIBUTE5_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(20, x.getAs("ATTRIBUTE5_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE5_D"))))
                      st.setDate(20, d1)
                    }
                  } else {
                    st.setDate(20, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE1_N") && x.getAs("ATTRIBUTE1_N") != null) {
                    st.setString(21, x.getAs("ATTRIBUTE1_N").toString())
                  } else {
                    st.setString(21, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE2_N") && x.getAs("ATTRIBUTE2_N") != null) {
                    st.setString(22, x.getAs("ATTRIBUTE2_N").toString())
                  } else {
                    st.setString(22, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_N") && x.getAs("ATTRIBUTE3_N") != null) {
                    st.setString(23, x.getAs("ATTRIBUTE3_N").toString())
                  } else {
                    st.setString(23, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_N") && x.getAs("ATTRIBUTE4_N") != null) {
                    st.setString(24, x.getAs("ATTRIBUTE4_N").toString())
                  } else {
                    st.setString(24, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_N") && x.getAs("ATTRIBUTE5_N") != null) {
                    st.setString(25, x.getAs("ATTRIBUTE5_N").toString())
                  } else {
                    st.setString(25, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE1_V") && x.getAs("ATTRIBUTE1_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE1_V"))) {
                    st.setString(26, x.getAs("ATTRIBUTE1_V").toString())
                  } else {
                    st.setString(26, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE2_V") && x.getAs("ATTRIBUTE2_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE2_V"))) {
                    st.setString(27, x.getAs("ATTRIBUTE2_V").toString())
                  } else {
                    st.setString(27, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE3_V") && x.getAs("ATTRIBUTE3_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE3_V"))) {
                    st.setString(28, x.getAs("ATTRIBUTE3_V").toString())
                  } else {
                    st.setString(28, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE4_V") && x.getAs("ATTRIBUTE4_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE4_V"))) {
                    st.setString(29, x.getAs("ATTRIBUTE4_V").toString())
                  } else {
                    st.setString(29, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE5_V") && x.getAs("ATTRIBUTE5_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE5_V"))) {
                    st.setString(30, x.getAs("ATTRIBUTE5_V").toString())
                  } else {
                    st.setString(30, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_V") && x.getAs("ATTRIBUTE6_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE6_V"))) {
                    st.setString(31, x.getAs("ATTRIBUTE6_V").toString())
                  } else {
                    st.setString(31, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_V") && x.getAs("ATTRIBUTE7_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE7_V"))) {
                    st.setString(32, x.getAs("ATTRIBUTE7_V").toString())
                  } else {
                    st.setString(32, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_V") && x.getAs("ATTRIBUTE8_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE8_V"))) {
                    st.setString(33, x.getAs("ATTRIBUTE8_V").toString())
                  } else {
                    st.setString(33, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_V") && x.getAs("ATTRIBUTE9_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE9_V"))) {
                    st.setString(34, x.getAs("ATTRIBUTE9_V").toString())
                  } else {
                    st.setString(34, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_V") && x.getAs("ATTRIBUTE10_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE10_V"))) {
                    st.setString(35, x.getAs("ATTRIBUTE10_V").toString())
                  } else {
                    st.setString(35, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE11_V") && x.getAs("ATTRIBUTE11_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE11_V"))) {
                    st.setString(36, x.getAs("ATTRIBUTE11_V").toString())
                  } else {
                    st.setString(36, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE12_V") && x.getAs("ATTRIBUTE12_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE12_V"))) {
                    st.setString(37, x.getAs("ATTRIBUTE12_V").toString())
                  } else {
                    st.setString(37, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE13_V") && x.getAs("ATTRIBUTE13_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE13_V"))) {
                    st.setString(38, x.getAs("ATTRIBUTE13_V").toString())
                  } else {
                    st.setString(38, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE14_V") && x.getAs("ATTRIBUTE14_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE14_V"))) {
                    st.setString(39, x.getAs("ATTRIBUTE14_V").toString())
                  } else {
                    st.setString(39, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE15_V") && x.getAs("ATTRIBUTE15_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE15_V"))) {
                    st.setString(40, x.getAs("ATTRIBUTE15_V").toString())
                  } else {
                    st.setString(40, null)
                  }
                  if (transds.keys.contains("DELIVERY_TYPE") && x.getAs("DELIVERY_TYPE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_TYPE"))) {
                    st.setString(41, x.getAs("DELIVERY_TYPE").toString())
                  } else {
                    st.setString(41, null)
                  }
                  if (transds.keys.contains("MAKE_GOOD_QUANTITY") && x.getAs("MAKE_GOOD_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(42, x.getAs("MAKE_GOOD_QUANTITY"))
                    } else {
                      st.setString(42, x.getAs("MAKE_GOOD_QUANTITY"))
                    }
                  } else {
                    st.setString(42, null)
                  }
                  if (transds.keys.contains("BONUS_QUANTITY") && x.getAs("BONUS_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(43, x.getAs("BONUS_QUANTITY"))
                    } else {
                      st.setString(43, x.getAs("BONUS_QUANTITY"))
                    }
                  } else {
                    st.setString(43, null)
                  }
                  if (transds.keys.contains("REPORT_DATE") && x.getAs("REPORT_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(44, x.getAs("REPORT_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("REPORT_DATE"))))
                      st.setDate(44, d1)
                    }
                  } else {
                    st.setDate(44, null)
                  }
                  if (transds.keys.contains("DELIVERY_DATE_TO") && x.getAs("DELIVERY_DATE_TO") != null) {
                    if (isBatch) {
                      st.setTimestamp(45, x.getAs("DELIVERY_DATE_TO"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_TO"))))
                      st.setDate(45, d1)
                    }
                  } else {
                    st.setDate(45, null)
                  }
                  if (transds.keys.contains("LEGACY_FROM_DATE") && x.getAs("LEGACY_FROM_DATE") != null) {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_FROM_DATE"))))
                    st.setDate(46, d1)
                  } else {
                    st.setDate(46, null)
                  }
                  if (transds.keys.contains("LEGACY_TO_DATE") && x.getAs("LEGACY_TO_DATE") != null) {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_TO_DATE"))))
                    st.setDate(47, d1)
                  } else {
                    st.setDate(47, null)
                  }
                  if (x.getAs("ORDER_ID") != null) {
                    st.setBigDecimal(48, x.getAs("ORDER_ID"))
                  } else {
                    st.setString(48, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE1") && x.getAs("PRICING_ATTRIBUTE1") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE1"))) {
                    st.setString(49, x.getAs("PRICING_ATTRIBUTE1").toString())
                  } else {
                    st.setString(49, null)
                  }
                  if (transds.keys.contains("OVERAGE") && x.getAs("OVERAGE") != null) {
                    if (isBatch) {
                      st.setBigDecimal(50, x.getAs("OVERAGE"))
                    } else {
                      st.setDouble(50, x.getAs("OVERAGE"))
                    }
                  } else {
                    st.setString(50, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE2") && x.getAs("PRICING_ATTRIBUTE2") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE2"))) {
                    st.setString(51, x.getAs("PRICING_ATTRIBUTE2").toString())
                  } else {
                    st.setString(51, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE3") && x.getAs("PRICING_ATTRIBUTE3") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE3"))) {
                    st.setString(52, x.getAs("PRICING_ATTRIBUTE3").toString())
                  } else {
                    st.setString(52, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE4") && x.getAs("PRICING_ATTRIBUTE4") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE4"))) {
                    st.setString(53, x.getAs("PRICING_ATTRIBUTE4").toString())
                  } else {
                    st.setString(53, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE5") && x.getAs("PRICING_ATTRIBUTE5") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE5"))) {
                    st.setString(54, x.getAs("PRICING_ATTRIBUTE5").toString())
                  } else {
                    st.setString(54, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE6") && x.getAs("PRICING_ATTRIBUTE6") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE6"))) {
                    st.setString(55, x.getAs("PRICING_ATTRIBUTE6").toString())
                  } else {
                    st.setString(55, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE7") && x.getAs("PRICING_ATTRIBUTE7") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE7"))) {
                    st.setString(56, x.getAs("PRICING_ATTRIBUTE7").toString())
                  } else {
                    st.setString(56, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE8") && x.getAs("PRICING_ATTRIBUTE8") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE8"))) {
                    st.setString(57, x.getAs("PRICING_ATTRIBUTE8").toString())
                  } else {
                    st.setString(57, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE9") && x.getAs("PRICING_ATTRIBUTE9") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE9"))) {
                    st.setString(58, x.getAs("PRICING_ATTRIBUTE9").toString())
                  } else {
                    st.setString(58, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE10") && x.getAs("PRICING_ATTRIBUTE10") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE10"))) {
                    st.setString(59, x.getAs("PRICING_ATTRIBUTE10").toString())
                  } else {
                    st.setString(59, null)
                  }
                  if (transds.keys.contains("TRACKING_OPTIONS") && x.getAs("TRACKING_OPTIONS") != null && !"".equalsIgnoreCase(x.getAs("TRACKING_OPTIONS"))) {
                    st.setString(60, x.getAs("TRACKING_OPTIONS").toString())
                  } else {
                    st.setString(60, null)
                  }

                  if (transds.keys.contains("PRICING_ATTRIBUTE11") && x.getAs("PRICING_ATTRIBUTE11") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE11"))) {
                    st.setString(61, x.getAs("PRICING_ATTRIBUTE11").toString())
                  } else {
                    st.setString(61, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE12") && x.getAs("PRICING_ATTRIBUTE12") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE12"))) {
                    st.setString(62, x.getAs("PRICING_ATTRIBUTE12").toString())
                  } else {
                    st.setString(62, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE13") && x.getAs("PRICING_ATTRIBUTE13") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE13"))) {
                    st.setString(63, x.getAs("PRICING_ATTRIBUTE13").toString())
                  } else {
                    st.setString(63, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE14") && x.getAs("PRICING_ATTRIBUTE14") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE14"))) {
                    st.setString(64, x.getAs("PRICING_ATTRIBUTE14").toString())
                  } else {
                    st.setString(64, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE15") && x.getAs("PRICING_ATTRIBUTE15") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE15"))) {
                    st.setString(65, x.getAs("PRICING_ATTRIBUTE15").toString())
                  } else {
                    st.setString(65, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE16") && x.getAs("PRICING_ATTRIBUTE16") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE16"))) {
                    st.setString(66, x.getAs("PRICING_ATTRIBUTE16").toString())
                  } else {
                    st.setString(66, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE17") && x.getAs("PRICING_ATTRIBUTE17") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE17"))) {
                    st.setString(67, x.getAs("PRICING_ATTRIBUTE17").toString())
                  } else {
                    st.setString(67, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE18") && x.getAs("PRICING_ATTRIBUTE18") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE18"))) {
                    st.setString(68, x.getAs("PRICING_ATTRIBUTE18").toString())
                  } else {
                    st.setString(68, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE19") && x.getAs("PRICING_ATTRIBUTE19") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE19"))) {
                    st.setString(69, x.getAs("PRICING_ATTRIBUTE19").toString())
                  } else {
                    st.setString(69, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE20") && x.getAs("PRICING_ATTRIBUTE20") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE20"))) {
                    st.setString(70, x.getAs("PRICING_ATTRIBUTE20").toString())
                  } else {
                    st.setString(70, null)
                  }
                  if (transds.keys.contains("PRICE") && x.getAs("PRICE") != null) {
                    if (isBatch) {
                      st.setBigDecimal(71, x.getAs("PRICE"))
                    } else {
                      st.setString(71, x.getAs("PRICE"))
                    }
                  } else {
                    st.setString(71, null)
                  }
                  if (transds.keys.contains("DELIVERY_PRICE") && x.getAs("DELIVERY_PRICE") != null) {
                    //var b = BigDecimal(x.getAs("DELIVERY_PRICE").toString())
                    //st.setString(72, b.setScale(2, BigDecimal.RoundingMode.HALF_UP).toString())
                    if (isBatch) {
                      st.setBigDecimal(72, x.getAs("DELIVERY_PRICE"))
                    } else {
                      st.setString(72, x.getAs("DELIVERY_PRICE").toString())
                    }
                  } else if (standardPricing == "Y") {
                    st.setBigDecimal(72, x.getAs("DELIVERY_PRICE"))
                  } else {
                    st.setString(72, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE21") && x.getAs("PRICING_ATTRIBUTE21") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE21"))) {
                    st.setString(73, x.getAs("PRICING_ATTRIBUTE21").toString())
                  } else {
                    st.setString(73, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE22") && x.getAs("PRICING_ATTRIBUTE22") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE22"))) {
                    st.setString(74, x.getAs("PRICING_ATTRIBUTE22").toString())
                  } else {
                    st.setString(74, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE23") && x.getAs("PRICING_ATTRIBUTE23") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE23"))) {
                    st.setString(75, x.getAs("PRICING_ATTRIBUTE23").toString())
                  } else {
                    st.setString(75, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE24") && x.getAs("PRICING_ATTRIBUTE24") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE24"))) {
                    st.setString(76, x.getAs("PRICING_ATTRIBUTE24").toString())
                  } else {
                    st.setString(76, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE25") && x.getAs("PRICING_ATTRIBUTE25") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE25"))) {
                    st.setString(77, x.getAs("PRICING_ATTRIBUTE25").toString())
                  } else {
                    st.setString(77, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE26") && x.getAs("PRICING_ATTRIBUTE26") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE26"))) {
                    st.setString(78, x.getAs("PRICING_ATTRIBUTE26").toString())
                  } else {
                    st.setString(78, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE27") && x.getAs("PRICING_ATTRIBUTE27") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE27"))) {
                    st.setString(79, x.getAs("PRICING_ATTRIBUTE27").toString())
                  } else {
                    st.setString(79, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE28") && x.getAs("PRICING_ATTRIBUTE28") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE28"))) {
                    st.setString(80, x.getAs("PRICING_ATTRIBUTE28").toString())
                  } else {
                    st.setString(80, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE29") && x.getAs("PRICING_ATTRIBUTE29") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE29"))) {
                    st.setString(81, x.getAs("PRICING_ATTRIBUTE29").toString())
                  } else {
                    st.setString(81, null)
                  }
                  if (transds.keys.contains("PRICING_ATTRIBUTE30") && x.getAs("PRICING_ATTRIBUTE30") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE30"))) {
                    st.setString(82, x.getAs("PRICING_ATTRIBUTE30").toString())
                  } else {
                    st.setString(82, null)
                  }
                  if (transds.keys.contains("LEGAL_ENTITY_ID") && x.getAs("LEGAL_ENTITY_ID") != null && !"".equalsIgnoreCase(x.getAs("LEGAL_ENTITY_ID"))) {
                    st.setDouble(83, x.getAs("LEGAL_ENTITY_ID"))
                  } else {
                    st.setString(83, null)
                  }
                  if (transds.keys.contains("UOM_CODE") && x.getAs("UOM_CODE") != null && !"".equalsIgnoreCase(x.getAs("UOM_CODE"))) {
                    st.setString(84, x.getAs("UOM_CODE").toString())
                  } else {
                    st.setString(84, null)
                  }
                  if (transds.keys.contains("CURRENCY_CODE") && x.getAs("CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("CURRENCY_CODE"))) {
                    st.setString(85, x.getAs("CURRENCY_CODE").toString())
                  } else {
                    st.setString(85, null)
                  }
                  if (transds.keys.contains("COMPONENT") && x.getAs("COMPONENT") != null && !"".equalsIgnoreCase(x.getAs("COMPONENT"))) {
                    st.setString(86, x.getAs("COMPONENT").toString())
                  } else {
                    st.setString(86, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUST_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUST_ORIG_SYS_REF"))) {
                    st.setString(87, x.getAs("SELL_TO_CUST_ORIG_SYS_REF").toString())
                  } else {
                    st.setString(87, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_ORIG_SYS_REF"))) {
                    st.setString(88, x.getAs("SELL_TO_SITE_ORIG_SYS_REF").toString())
                  } else {
                    st.setString(88, null)
                  }
                  if (transds.keys.contains("REQUEST_ID") && x.getAs("REQUEST_ID") != null && !"".equalsIgnoreCase(x.getAs("REQUEST_ID"))) {
                    st.setDouble(89, x.getAs("REQUEST_ID"))
                  } else {
                    st.setString(89, null)
                  }
                  if (transds.keys.contains("FIN_APP_ORG_ID") && x.getAs("FIN_APP_ORG_ID") != null) {
                    if (isBatch) {
                      st.setBigDecimal(90, x.getAs("FIN_APP_ORG_ID"))
                    } else {
                      st.setString(90, x.getAs("FIN_APP_ORG_ID"))
                    }
                  } else {
                    st.setString(90, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_NUMBER"))) {
                    st.setString(91, x.getAs("SELL_TO_SITE_NUMBER").toString())
                  } else {
                    st.setString(91, null)
                  }
                  if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                    || transds.keys.contains("SELL_TO_SITE_NUMBER")
                    || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUSTOMER_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUSTOMER_NUMBER"))) {
                    st.setString(92, x.getAs("SELL_TO_CUSTOMER_NUMBER").toString())
                  } else {
                    st.setString(92, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_N") && x.getAs("ATTRIBUTE6_N") != null) {
                    st.setString(93, x.getAs("ATTRIBUTE6_N").toString())
                  } else {
                    st.setString(93, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_N") && x.getAs("ATTRIBUTE7_N") != null) {
                    st.setString(94, x.getAs("ATTRIBUTE7_N").toString())
                  } else {
                    st.setString(94, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_N") && x.getAs("ATTRIBUTE8_N") != null) {
                    st.setString(95, x.getAs("ATTRIBUTE8_N").toString())
                  } else {
                    st.setString(95, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_N") && x.getAs("ATTRIBUTE9_N") != null) {
                    st.setString(96, x.getAs("ATTRIBUTE9_N").toString())
                  } else {
                    st.setString(96, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_N") && x.getAs("ATTRIBUTE10_N") != null) {
                    st.setString(97, x.getAs("ATTRIBUTE10_N").toString())
                  } else {
                    st.setString(97, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(98, x.getAs("ATTRIBUTE6_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                      st.setDate(98, d1)
                    }
                  } else {
                    st.setDate(98, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE7_D") && x.getAs("ATTRIBUTE7_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(99, x.getAs("ATTRIBUTE7_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE7_D"))))
                      st.setDate(99, d1)
                    }
                  } else {
                    st.setDate(99, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE8_D") && x.getAs("ATTRIBUTE8_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(100, x.getAs("ATTRIBUTE8_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE8_D"))))
                      st.setDate(100, d1)
                    }
                  } else {
                    st.setDate(100, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE9_D") && x.getAs("ATTRIBUTE9_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(101, x.getAs("ATTRIBUTE9_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE9_D"))))
                      st.setDate(101, d1)
                    }
                  } else {
                    st.setDate(101, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE10_D") && x.getAs("ATTRIBUTE10_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(102, x.getAs("ATTRIBUTE10_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE10_D"))))
                      st.setDate(102, d1)
                    }
                  } else {
                    st.setDate(102, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE16_V") && x.getAs("ATTRIBUTE16_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE16_V"))) {
                    st.setString(103, x.getAs("ATTRIBUTE16_V").toString())
                  } else {
                    st.setString(103, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE17_V") && x.getAs("ATTRIBUTE17_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE17_V"))) {
                    st.setString(104, x.getAs("ATTRIBUTE17_V").toString())
                  } else {
                    st.setString(104, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE18_V") && x.getAs("ATTRIBUTE18_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE18_V"))) {
                    st.setString(105, x.getAs("ATTRIBUTE18_V").toString())
                  } else {
                    st.setString(105, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE19_V") && x.getAs("ATTRIBUTE19_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE19_V"))) {
                    st.setString(106, x.getAs("ATTRIBUTE19_V").toString())
                  } else {
                    st.setString(106, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE20_V") && x.getAs("ATTRIBUTE20_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE20_V"))) {
                    st.setString(107, x.getAs("ATTRIBUTE20_V").toString())
                  } else {
                    st.setString(107, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE21_V") && x.getAs("ATTRIBUTE21_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE21_V"))) {
                    st.setString(108, x.getAs("ATTRIBUTE21_V").toString())
                  } else {
                    st.setString(108, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE22_V") && x.getAs("ATTRIBUTE22_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE22_V"))) {
                    st.setString(109, x.getAs("ATTRIBUTE22_V").toString())
                  } else {
                    st.setString(109, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE23_V") && x.getAs("ATTRIBUTE23_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE23_V"))) {
                    st.setString(110, x.getAs("ATTRIBUTE23_V").toString())
                  } else {
                    st.setString(110, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE24_V") && x.getAs("ATTRIBUTE24_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE24_V"))) {
                    st.setString(111, x.getAs("ATTRIBUTE24_V").toString())
                  } else {
                    st.setString(111, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE25_V") && x.getAs("ATTRIBUTE25_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE25_V"))) {
                    st.setString(112, x.getAs("ATTRIBUTE25_V").toString())
                  } else {
                    st.setString(112, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE26_V") && x.getAs("ATTRIBUTE26_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE26_V"))) {
                    st.setString(113, x.getAs("ATTRIBUTE26_V").toString())
                  } else {
                    st.setString(113, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE27_V") && x.getAs("ATTRIBUTE27_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE27_V"))) {
                    st.setString(114, x.getAs("ATTRIBUTE27_V").toString())
                  } else {
                    st.setString(114, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE28_V") && x.getAs("ATTRIBUTE28_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE28_V"))) {
                    st.setString(115, x.getAs("ATTRIBUTE28_V").toString())
                  } else {
                    st.setString(115, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE29_V") && x.getAs("ATTRIBUTE29_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE29_V"))) {
                    st.setString(116, x.getAs("ATTRIBUTE29_V").toString())
                  } else {
                    st.setString(116, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE30_V") && x.getAs("ATTRIBUTE30_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE30_V"))) {
                    st.setString(117, x.getAs("ATTRIBUTE30_V").toString())
                  } else {
                    st.setString(117, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE31_V") && x.getAs("ATTRIBUTE31_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE31_V"))) {
                    st.setString(118, x.getAs("ATTRIBUTE31_V").toString())
                  } else {
                    st.setString(118, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE32_V") && x.getAs("ATTRIBUTE32_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE32_V"))) {
                    st.setString(119, x.getAs("ATTRIBUTE32_V").toString())
                  } else {
                    st.setString(119, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE33_V") && x.getAs("ATTRIBUTE33_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE33_V"))) {
                    st.setString(120, x.getAs("ATTRIBUTE33_V").toString())
                  } else {
                    st.setString(120, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE34_V") && x.getAs("ATTRIBUTE34_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE34_V"))) {
                    st.setString(121, x.getAs("ATTRIBUTE34_V").toString())
                  } else {
                    st.setString(121, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE35_V") && x.getAs("ATTRIBUTE35_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE35_V"))) {
                    st.setString(122, x.getAs("ATTRIBUTE35_V").toString())
                  } else {
                    st.setString(122, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE36_V") && x.getAs("ATTRIBUTE36_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE36_V"))) {
                    st.setString(123, x.getAs("ATTRIBUTE36_V").toString())
                  } else {
                    st.setString(123, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE37_V") && x.getAs("ATTRIBUTE37_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE37_V"))) {
                    st.setString(124, x.getAs("ATTRIBUTE37_V").toString())
                  } else {
                    st.setString(124, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE38_V") && x.getAs("ATTRIBUTE38_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE38_V"))) {
                    st.setString(125, x.getAs("ATTRIBUTE38_V").toString())
                  } else {
                    st.setString(125, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE39_V") && x.getAs("ATTRIBUTE39_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE39_V"))) {
                    st.setString(126, x.getAs("ATTRIBUTE39_V").toString())
                  } else {
                    st.setString(126, null)
                  }
                  if (transds.keys.contains("ATTRIBUTE40_V") && x.getAs("ATTRIBUTE40_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE40_V"))) {
                    st.setString(127, x.getAs("ATTRIBUTE40_V").toString())
                  } else {
                    st.setString(127, null)
                  }
                  st.setString(128, lit(jobConcReqId).toString())
                  if (transds.keys.contains("PAYMENT_INVOICE_NUMBER") && x.getAs("PAYMENT_INVOICE_NUMBER") != null
                    && !"".equalsIgnoreCase(x.getAs("PAYMENT_INVOICE_NUMBER"))
                    && !"SELL".equalsIgnoreCase(x.getAs("INTENT"))) {
                    st.setString(129, x.getAs("PAYMENT_INVOICE_NUMBER").toString())
                  } else {
                    st.setString(129, null)
                  }
                  if (!"SELL".equalsIgnoreCase(x.getAs("INTENT")) && (x.getAs("PRICE_OVERRIDE") == "Y" || x.getAs("COST_OVERRIDE") == "Y")
                    && (transds.keys.contains("PAYABLE_AMT") && x.getAs("PAYABLE_AMT") != null)) {
                    st.setString(130, "COSTED")
                  } else if (!"SELL".equalsIgnoreCase(x.getAs("INTENT"))
                    && (transds.keys.contains("PAYMENT_STATUS") && x.getAs("PAYMENT_STATUS") != null && !"".equalsIgnoreCase(x.getAs("PAYMENT_STATUS")))) {
                    st.setString(130, x.getAs("PAYMENT_STATUS"))
                  } else if (!"SELL".equalsIgnoreCase(x.getAs("INTENT"))) {
                    st.setString(130, "DRAFT")
                  } else {
                    st.setString(130, null)
                  }
                  if (transds.keys.contains("VENDOR_SITE_CODE") && x.getAs("SUPPLIER_SITE_ID") != null && !"".equalsIgnoreCase(x.getAs("SUPPLIER_SITE_ID").toString())) {
                    st.setString(131, x.getAs("SUPPLIER_SITE_ID").toString())
                  } else {
                    st.setString(131, null)
                  }
                  if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                    st.setString(132, sourceds.getOrElse(x.getAs("SOURCE"), null))
                  } else {
                    st.setString(132, null)
                  }
                  if (transds.keys.contains("CREATIVE_IDENTIFIER") && x.getAs("CREATIVE_IDENTIFIER") != null) {
                    if (isBatch) {
                      st.setBigDecimal(133, x.getAs("CREATIVE_IDENTIFIER"))
                    } else {
                      st.setString(133, x.getAs("CREATIVE_IDENTIFIER"))
                    }
                  } else {
                    st.setString(133, null)
                  }
                  if (transds.keys.contains("CREATIVE_NAME") && x.getAs("CREATIVE_NAME") != null && !"".equalsIgnoreCase(x.getAs("CREATIVE_NAME"))) {
                    st.setString(134, x.getAs("CREATIVE_NAME"))
                  } else {
                    st.setString(134, null)
                  }
                  if (transds.keys.contains("ADVERTISER") && x.getAs("ADVERTISER") != null && !"".equalsIgnoreCase(x.getAs("ADVERTISER"))) {
                    st.setString(135, x.getAs("ADVERTISER"))
                  } else {
                    st.setString(135, null)
                  }
                  if (transds.keys.contains("CAMPAIGN_NAME") && x.getAs("CAMPAIGN_NAME") != null && !"".equalsIgnoreCase(x.getAs("CAMPAIGN_NAME"))) {
                    st.setString(136, x.getAs("CAMPAIGN_NAME"))
                  } else {
                    st.setString(136, null)
                  }
                  if (transds.keys.contains("CAMPAIGN_IDENTIFIER") && x.getAs("CAMPAIGN_IDENTIFIER") != null) {
                    if (isBatch) {
                      st.setBigDecimal(137, x.getAs("CAMPAIGN_IDENTIFIER"))
                    } else {
                      st.setString(137, x.getAs("CAMPAIGN_IDENTIFIER"))
                    }
                  } else {
                    st.setString(137, null)
                  }
                  if (transds.keys.contains("PAY_BU_NAME") && x.getAs("PAY_BU_ID") != null && !"".equalsIgnoreCase(x.getAs("PAY_BU_ID").toString())) {
                    st.setString(138, x.getAs("PAY_BU_ID").toString())
                  } else {
                    st.setString(138, null)
                  }
                  if (transds.keys.contains("PAY_CURRENCY") && x.getAs("PAY_CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("PAY_CURRENCY_CODE").toString())) {
                    st.setString(139, x.getAs("PAY_CURRENCY_CODE").toString())
                  } else {
                    st.setString(139, null)
                  }
                  if (transds.keys.contains("BILL_AMOUNT") && x.getAs("BILL_AMOUNT") != null) {
                    if (isBatch) {
                      st.setBigDecimal(140, x.getAs("BILL_AMOUNT"))
                    } else {
                      st.setString(140, x.getAs("BILL_AMOUNT").toString())
                    }
                  } else if (!(transds.keys.contains("BILL_AMOUNT")) && x.getAs("BILL_AMOUNT") != null) {
                    st.setBigDecimal(140, x.getAs("BILL_AMOUNT"))
                  } else if (standardPricing == "Y") {
                    st.setBigDecimal(140, x.getAs("BILL_AMOUNT"))
                  } else {
                    st.setString(140, null)
                  }
                  if (transds.keys.contains("PAYABLE_AMT") && x.getAs("PAYABLE_AMT") != null) {
                    if (isBatch) {
                      st.setBigDecimal(141, x.getAs("PAYABLE_AMT"))
                    } else {
                      st.setString(141, x.getAs("PAYABLE_AMT").toString())
                    }
                  } else if (!(transds.keys.contains("PAYABLE_AMT")) && x.getAs("PAYABLE_AMT") != null) {
                    st.setBigDecimal(141, x.getAs("PAYABLE_AMT"))
                  } else {
                    st.setString(141, null)
                  }
                  if (cols.contains("PRICE_OVERRIDE") && x.getAs("PRICE_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("PRICE_OVERRIDE").toString())) {
                    st.setString(142, x.getAs("PRICE_OVERRIDE").toString())
                  } else if (standardPricing == "Y") {
                    st.setString(142, x.getAs("PRICE_OVERRIDE"))
                  } else {
                    st.setString(142, null)
                  }
                  if (cols.contains("COST_OVERRIDE") && x.getAs("COST_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("COST_OVERRIDE").toString())) {
                    st.setString(143, x.getAs("COST_OVERRIDE").toString())
                  } else {
                    st.setString(143, null)
                  }
                  if (cols.contains("PRICED_QUANTITY") && x.getAs("PRICED_QUANTITY") != null) {
                    if (isBatch) {
                      st.setBigDecimal(144, x.getAs("PRICED_QUANTITY"))
                    } else {
                      st.setString(144, x.getAs("PRICED_QUANTITY").toString())
                    }
                  } else if (standardPricing == "Y") {
                    st.setBigDecimal(144, x.getAs("PRICED_QUANTITY"))
                  }
                  else {
                    st.setString(144, null)
                  }
                  if (cols.contains("USER_PRICED_FLAG") && x.getAs("USER_PRICED_FLAG") != null) {
                  st.setString(145, x.getAs("USER_PRICED_FLAG").toString())
                  } else {
                    st.setString(145, null)
                  }
                  st.setString(146, x.getAs("USER_COSTED_FLAG").toString())
                  if (cols.contains("PRICED_DATE") && x.getAs("PRICED_DATE") != null) {
                    st.setDate(147, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("PRICED_DATE")))))
                  } else if (standardPricing == "Y") {
                    st.setDate(147, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("PRICED_DATE")))))
                  } else {
                    st.setString(147, null)
                  }
                  if (cols.contains("COSTED_DATE") && x.getAs("COSTED_DATE") != null) {
                    st.setDate(148, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("COSTED_DATE")))))
                  } else {
                    st.setString(148, null)
                  }
                  st.setString(149, lit(jobConcReqId).toString())
                  if (cols.contains("HIERARCHY_ATTRIBUTE1") && x.getAs("HIERARCHY_ATTRIBUTE1") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE1"))) {
                    st.setString(150, x.getAs("HIERARCHY_ATTRIBUTE1"))
                  } else {
                    st.setString(150, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE1_V") && x.getAs("HIERARCHY_ATTRIBUTE1_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE1_V"))) {
                    st.setString(151, x.getAs("HIERARCHY_ATTRIBUTE1_V"))
                  } else {
                    st.setString(151, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE2") && x.getAs("HIERARCHY_ATTRIBUTE2") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE2"))) {
                    st.setString(152, x.getAs("HIERARCHY_ATTRIBUTE2"))
                  } else {
                    st.setString(152, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE2_V") && x.getAs("HIERARCHY_ATTRIBUTE2_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE2_V"))) {
                    st.setString(153, x.getAs("HIERARCHY_ATTRIBUTE2_V"))
                  } else {
                    st.setString(153, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE3") && x.getAs("HIERARCHY_ATTRIBUTE3") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE3"))) {
                    st.setString(154, x.getAs("HIERARCHY_ATTRIBUTE3"))
                  } else {
                    st.setString(154, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE3_V") && x.getAs("HIERARCHY_ATTRIBUTE3_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE3_V"))) {
                    st.setString(155, x.getAs("HIERARCHY_ATTRIBUTE3_V"))
                  } else {
                    st.setString(155, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE4") && x.getAs("HIERARCHY_ATTRIBUTE4") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE4"))) {
                    st.setString(156, x.getAs("HIERARCHY_ATTRIBUTE4"))
                  } else {
                    st.setString(156, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE4_V") && x.getAs("HIERARCHY_ATTRIBUTE4_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE4_V"))) {
                    st.setString(157, x.getAs("HIERARCHY_ATTRIBUTE4_V"))
                  } else {
                    st.setString(157, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE5") && x.getAs("HIERARCHY_ATTRIBUTE5") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE5"))) {
                    st.setString(158, x.getAs("HIERARCHY_ATTRIBUTE5"))
                  } else {
                    st.setString(158, null)
                  }
                  if (cols.contains("HIERARCHY_ATTRIBUTE5_V") && x.getAs("HIERARCHY_ATTRIBUTE5_V") != null &&
                    !"".equalsIgnoreCase(x.getAs("HIERARCHY_ATTRIBUTE5_V"))) {
                    st.setString(159, x.getAs("HIERARCHY_ATTRIBUTE5_V"))
                  } else {
                    st.setString(159, null)
                  }
                  if (transds.keys.contains("SUPPLIER") && x.getAs("SUPPLIER_ID") != null &&
                    !"".equalsIgnoreCase(x.getAs("SUPPLIER_ID").toString())) {
                    st.setString(160, x.getAs("SUPPLIER_ID").toString())
                  } else {
                    st.setString(160, null)
                  }
                  if (cols.contains("ASSET_SERIAL_NUMBER") && x.getAs("ASSET_SERIAL_NUMBER") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_SERIAL_NUMBER"))) {
                    st.setString(161, x.getAs("ASSET_SERIAL_NUMBER"))
                  } else {
                    st.setString(161, null)
                  }
                  if (cols.contains("ASSET_TXN_NO") && x.getAs("ASSET_TXN_NO") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_TXN_NO"))) {
                    st.setString(162, x.getAs("ASSET_TXN_NO"))
                  } else {
                    st.setString(162, null)
                  }
                  if (cols.contains("ASSET_BOOKING_REF_NO") && x.getAs("ASSET_BOOKING_REF_NO") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_BOOKING_REF_NO"))) {
                    st.setString(163, x.getAs("ASSET_BOOKING_REF_NO"))
                  } else {
                    st.setString(163, null)
                  }
                  if (cols.contains("ASSET_ASSET_TYPE") && x.getAs("ASSET_ASSET_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_ASSET_TYPE"))) {
                    st.setString(164, x.getAs("ASSET_ASSET_TYPE"))
                  } else {
                    st.setString(164, null)
                  }
                  if (transds.keys.contains("ASSET_START_DATE") && x.getAs("ASSET_START_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(165, x.getAs("ASSET_START_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_START_DATE"))))
                      st.setDate(165, d1)
                    }
                  } else {
                    st.setDate(165, null)
                  }
                  if (transds.keys.contains("ASSET_END_DATE") && x.getAs("ASSET_END_DATE") != null) {
                    if (isBatch) {
                      st.setTimestamp(166, x.getAs("ASSET_END_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_END_DATE"))))
                      st.setDate(166, d1)
                    }
                  } else {
                    st.setDate(166, null)
                  }
                  if (cols.contains("ASSET_CHKOUT_LOCATION") && x.getAs("ASSET_CHKOUT_LOCATION") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_CHKOUT_LOCATION"))) {
                    st.setString(167, x.getAs("ASSET_CHKOUT_LOCATION"))
                  } else {
                    st.setString(167, null)
                  }
                  if (revEventFlag == "Y") {
                    st.setString(168, "Y")
                  } else {
                    st.setString(168, "N")
                  }
                  if (cols.contains("ASSET_NUMBER") && x.getAs("ASSET_NUMBER") != null &&
                    !"".equalsIgnoreCase(x.getAs("ASSET_NUMBER"))) {
                    st.setString(169, x.getAs("ASSET_NUMBER"))
                  } else {
                    st.setString(169, null)
                  }
                  if (cols.contains("COST_LINE_TYPE") && x.getAs("COST_LINE_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_LINE_TYPE"))) {
                    st.setString(170, costLineTypeds(x.getAs("COST_LINE_TYPE")))

                  }  else {
                      st.setString(170, "ACTUALS")
                    }

                  if (cols.contains("COST_COMPONENT_NAME") && x.getAs("COST_COMPONENT_NAME") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_COMPONENT_NAME"))) {
                    st.setString(171, x.getAs("COST_COMPONENT_NAME"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(171, defaultCC.toString())
                    } else {
                      st.setString(171, null)
                    }
                  }
                  if (cols.contains("EXCHANGE_RATE") && x.getAs("EXCHANGE_RATE") != null &&
                    !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE"))) {
                    st.setString(172, x.getAs("EXCHANGE_RATE"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(172, "1")
                    } else {
                      st.setString(172, null)
                    }
                  }
                  if (cols.contains("COST_REFRESH_FLAG") && x.getAs("COST_REFRESH_FLAG") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_REFRESH_FLAG"))) {
                    st.setString(173, x.getAs("COST_REFRESH_FLAG"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(173, "Y")
                    } else {
                      st.setString(173, null)
                    }
                  }
                  if (cols.contains("COST_TRANS_CURRENCY_CODE") && x.getAs("COST_TRANS_CURRENCY_CODE") != null &&
                    !"".equalsIgnoreCase(x.getAs("COST_TRANS_CURRENCY_CODE"))) {
                    st.setString(174, x.getAs("COST_TRANS_CURRENCY_CODE"))
                  } else {
                    if (costMgtFlag == "Yes") {
                      st.setString(174, "USD")
                    } else {
                      st.setString(174, null)
                    }
                  }
                  if (cols.contains("EXCHANGE_RATE_DATE") && x.getAs("EXCHANGE_RATE_DATE") != null &&
                    !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE_DATE"))) {
                    if (isBatch) {
                      st.setTimestamp(175, x.getAs("EXCHANGE_RATE_DATE"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("EXCHANGE_RATE_DATE"))))
                      st.setDate(175, d1)
                    }
                  } else {
                    if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                      if (isBatch) {
                        st.setTimestamp(175, x.getAs("ATTRIBUTE6_D"))
                      } else {
                        var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                        st.setDate(175, d1)
                      }
                    } else {

                      if (costMgtFlag == "Yes") {
                        if (isBatch) {
                          st.setTimestamp(175, x.getAs("DELIVERY_DATE_FROM"))
                        } else {
                          var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                          st.setDate(175, d1)
                        }
                      } else {
                        st.setString(175, null)
                      }

                    }
                  }
                  if (cols.contains("REVENUE_LINE_TYPE") && x.getAs("REVENUE_LINE_TYPE") != null &&
                    !"".equalsIgnoreCase(x.getAs("REVENUE_LINE_TYPE"))) {
                    st.setString(176, costLineTypeds(x.getAs("REVENUE_LINE_TYPE")))
                  } else if (revAccrFlag == "N") {
                      st.setString(176, "ACTUALS")
                    } else if (revAccrFlag == "Y" && (deliver_status == "DRAFT" || deliver_status =="PENDING")) {
                    st.setString(176, "ACCRUALS")
                   } else {
                      st.setString(176, null)
                    }
                  if (standardPricing == "Y"){
                    st.setString(177, x.getAs("PRICING_RULE_ID"))
                  }else{
                    st.setString(177, null)
                  }
                  st.addBatch();
                  //println("add record no:  " + j)
                  j = j + 1
                }
                st.executeBatch()
                dbc.commit()
                i = i + 1
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Stack Trace: " + ex.printStackTrace())
              //println("Exception String: " + ex.toString())
              jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
              jobStatus = false
            }
          }
          if (billRunSubsetReprocessFlag == "Y" ) {

			  println(s"Updating Orders and Lines with Subset Reprocess Flag" + Calendar.getInstance().getTime())
			  val orderHdrUpdQuery = s""" UPDATE order_header_all SET BILL_RUN_REPROCESS_FLAG = 'Y' WHERE  ORDER_ID = ? """.stripMargin
			  
			  val orderLineUpdQuery = s""" UPDATE order_lines_all SET BILL_RUN_REPROCESS_FLAG = 'Y' WHERE  LINE_ID = ? """.stripMargin

			  val orderHdrUpdDf = insertValidDF.select("ORDER_ID").distinct()
			  println("Order Header Update DF" + orderHdrUpdDf.count() )
			  orderHdrUpdDf.cache()
			  orderHdrUpdDf.show(false)

			  val orderLineUpdDf = insertValidDF.select("LINE_ID").distinct()
			  println("Order Line Update DF" + orderLineUpdDf.count() )
			  orderLineUpdDf.cache()
			  orderLineUpdDf.show(false)	

			  println("Order Header Update DF" + orderHdrUpdDf.count() )

				  if(!orderHdrUpdDf.isEmpty) {
					orderHdrUpdDf.rdd.mapPartitions((d: Iterator[Row]) => Iterator(d)).foreach { batch =>
					  val dbc: Connection = DriverManager.getConnection(dbHost,dbUserName,dbPassword)
					  dbc.setAutoCommit(false)
					  val st: PreparedStatement = dbc.prepareStatement(orderHdrUpdQuery)
					  batch.grouped(1000).foreach { session =>
						session.foreach { x =>
						  if (x.getAs(("ORDER_ID")) != null) {
							st.setString(1,x.getAs(("ORDER_ID")).toString)
						  } else {
							st.setString(1,null)
						  }
						  st.addBatch()
						}
						st.executeBatch()
						dbc.commit()
					  }
					  dbc.close()
					}
				  }		  
				println("updating Bill Run Flag On Order Header complete!")


				  if(!orderLineUpdDf.isEmpty) {
					orderLineUpdDf.rdd.mapPartitions((d: Iterator[Row]) => Iterator(d)).foreach { batch =>
					  val dbc: Connection = DriverManager.getConnection(dbHost,dbUserName,dbPassword)
					  dbc.setAutoCommit(false)
					  val st: PreparedStatement = dbc.prepareStatement(orderLineUpdQuery)
					  batch.grouped(1000).foreach { session =>
						session.foreach { x =>
						  if (x.getAs(("LINE_ID")) != null) {
							st.setString(1,x.getAs(("LINE_ID")).toString)
						  } else {
							st.setString(1,null)
						  }
						  st.addBatch()
						}
						st.executeBatch()
						dbc.commit()
					  }
					  dbc.close()
					}
				  }
			println("updating Bill Run Flag On Order Lines complete!")	
			}	
        }

        if (insertValidDFcount > 0) {
          println("Inserting tcv refresh flag")
          val distLines = insertValidDF.select("LINE_ID").distinct()
          val lineUpdQry: String = """update adorb.order_lines_all set TCV_REFRESH_FLAG = 'Y',last_update_date = sysdate  where line_id = ?"""
          try {
            distLines.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
              val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
              dbc.setAutoCommit(false);
              val st: PreparedStatement = dbc.prepareStatement(lineUpdQry)
              var i = 0
              var j = 1
              batch.grouped(5000).foreach { session =>
                session.foreach { x =>
                  st.setBigDecimal(1, x.getAs("LINE_ID"))
                  st.addBatch();
                  j = j + 1
                }
                st.executeBatch()
                dbc.commit()
                i = i + 1
              }
              dbc.close()
            }
          } catch {
            case ex: Exception => {
              println("Exception Stack Trace: " + ex.printStackTrace())
              //println("Exception String: " + ex.toString())
              jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
              jobStatus = false
            }
          }
        }
        println("Step 20 " + Calendar.getInstance().getTime())
        println("insert adjustments ")
        //allValidAdj.show(false)
        var adjInsertQry: String =
          """insert into ORDER_DELIVERIES_ALL (DELIVERY_ID,LINE_ID,SOURCE,DELIVERED_QUANTITY,CLICKED_QUANTITY,DELIVERY_DATE_FROM,DELIVERY_REFERENCE,COST,DELIVERY_STATUS,CREATION_DATE,
                              CREATED_BY,LAST_UPDATE_DATE,LAST_UPDATED_BY,ORG_ID,TENANT_ID,ATTRIBUTE_CONTEXT,ATTRIBUTE1_D,
                              ATTRIBUTE2_D,ATTRIBUTE3_D,ATTRIBUTE4_D,ATTRIBUTE5_D,ATTRIBUTE1_N,ATTRIBUTE2_N,ATTRIBUTE3_N,ATTRIBUTE4_N,
                              ATTRIBUTE5_N,ATTRIBUTE1_V,ATTRIBUTE2_V,ATTRIBUTE3_V,ATTRIBUTE4_V,ATTRIBUTE5_V,ATTRIBUTE6_V,ATTRIBUTE7_V,
                              ATTRIBUTE8_V,ATTRIBUTE9_V,ATTRIBUTE10_V,ATTRIBUTE11_V,ATTRIBUTE12_V,ATTRIBUTE13_V,ATTRIBUTE14_V,ATTRIBUTE15_V,
                              DELIVERY_TYPE,MAKE_GOOD_QUANTITY,BONUS_QUANTITY,REPORT_DATE,DELIVERY_DATE_TO,
                              LEGACY_FROM_DATE,LEGACY_TO_DATE,ORDER_ID,PRICING_ATTRIBUTE1,OVERAGE,PRICING_ATTRIBUTE2,PRICING_ATTRIBUTE3,PRICING_ATTRIBUTE4,PRICING_ATTRIBUTE5,
                              PRICING_ATTRIBUTE6,PRICING_ATTRIBUTE7,PRICING_ATTRIBUTE8,PRICING_ATTRIBUTE9,PRICING_ATTRIBUTE10,
                              TRACKING_OPTIONS,PRICING_ATTRIBUTE11,PRICING_ATTRIBUTE12,
                              PRICING_ATTRIBUTE13,PRICING_ATTRIBUTE14,PRICING_ATTRIBUTE15,PRICING_ATTRIBUTE16,PRICING_ATTRIBUTE17,
                              PRICING_ATTRIBUTE18,PRICING_ATTRIBUTE19,PRICING_ATTRIBUTE20,PRICE,DELIVERY_PRICE,
                              PRICING_ATTRIBUTE21,PRICING_ATTRIBUTE22,PRICING_ATTRIBUTE23,PRICING_ATTRIBUTE24,PRICING_ATTRIBUTE25,
                              PRICING_ATTRIBUTE26,PRICING_ATTRIBUTE27,PRICING_ATTRIBUTE28,PRICING_ATTRIBUTE29,PRICING_ATTRIBUTE30,
                              LEGAL_ENTITY_ID,UOM_CODE,CURRENCY_CODE,COMPONENT,SELL_TO_CUST_ORIG_SYS_REF,SELL_TO_SITE_ORIG_SYS_REF,REQUEST_ID,
                              FIN_APP_ORG_ID,ADJUSTMENT_DELIVERY_TYPE,SELL_TO_SITE_NUMBER,SELL_TO_CUSTOMER_NUMBER,  ATTRIBUTE6_N, ATTRIBUTE7_N,
                              ATTRIBUTE8_N,  ATTRIBUTE9_N,  ATTRIBUTE10_N, ATTRIBUTE6_D, ATTRIBUTE7_D, ATTRIBUTE8_D, ATTRIBUTE9_D, ATTRIBUTE10_D,
                              ATTRIBUTE16_V, ATTRIBUTE17_V, ATTRIBUTE18_V, ATTRIBUTE19_V, ATTRIBUTE20_V, ATTRIBUTE21_V, ATTRIBUTE22_V, ATTRIBUTE23_V,
                              ATTRIBUTE24_V, ATTRIBUTE25_V, ATTRIBUTE26_V, ATTRIBUTE27_V, ATTRIBUTE28_V, ATTRIBUTE29_V, ATTRIBUTE30_V, ATTRIBUTE31_V,
                              ATTRIBUTE32_V, ATTRIBUTE33_V, ATTRIBUTE34_V, ATTRIBUTE35_V, ATTRIBUTE36_V, ATTRIBUTE37_V, ATTRIBUTE38_V, ATTRIBUTE39_V,
                              ATTRIBUTE40_V, BATCH_NUMBER, SUPPLIER_SITE_ID, SOURCE_ID, CREATIVE_IDENTIFIER, CREATIVE_NAME, ADVERTISER, CAMPAIGN_NAME,
                              CAMPAIGN_IDENTIFIER,PAY_ORG_ID,PAY_CURRENCY,BILL_AMOUNT,PAYABLE_AMT,PRICE_OVERRIDE,COST_OVERRIDE,PRICED_QUANTITY,
                              USER_PRICED_FLAG,USER_COSTED_FLAG,PRICED_DATE,COSTED_DATE,AUDIT_REQ_ID,SUPPLIER_ID,ASSET_SERIAL_NUMBER, ASSET_TXN_NO,
                              ASSET_BOOKING_REF_NO, ASSET_ASSET_TYPE, ASSET_START_DATE,ASSET_END_DATE,ASSET_CHKOUT_LOCATION,REV_EVENT_FLAG,
                              ASSET_NUMBER, COST_LINE_TYPE, COST_COMPONENT_NAME, EXCHANGE_RATE, COST_REFRESH_FLAG, COST_TRANS_CURRENCY_CODE, EXCHANGE_RATE_DATE,
                              REVENUE_LINE_TYPE,PRICING_RULE_ID)
                              VALUES (ORD_DELIVERIES_S.NEXTVAL,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
                              ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
                ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) """;
        try {
          allValidAdj.rdd.mapPartitions((d) => Iterator(d)).foreach { batch =>
            val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
            dbc.setAutoCommit(false);
            val st: PreparedStatement = dbc.prepareStatement(adjInsertQry)
            var i = 0
            var j = 1
            val now = Calendar.getInstance().getTime()
            var curFormat = new SimpleDateFormat("yyyy-MM-dd")
            var dtFormat = new SimpleDateFormat(dateFormat1) //("yyyy-MM-dd")
            batch.grouped(5000).foreach { session =>
              session.foreach { x =>
                val deliver_status = if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                  x.getAs("DELIVERY_STATUS")
                } else {
                  "DRAFT".toString
                }
                var pr = cds.getOrElse(x.getAs("ORDER_CURRENCY_CODE"), "2").toInt
                st.setBigDecimal(1, x.getAs("LINE_ID"))
                if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                  st.setString(2, x.getAs("SOURCE"))
                } else {
                  st.setString(2, null)
                }
                if (x.getAs("ACTL_DELIVERED_QUANTITY") != null) {
                  st.setDouble(3, x.getAs("ACTL_DELIVERED_QUANTITY"))
                } else {
                  st.setString(3, null)
                }
                if (transds.keys.contains("CLICKED_QUANTITY") && x.getAs("CLICKED_QUANTITY") != null) {
                  if (isBatch) {
                    st.setBigDecimal(4, x.getAs("CLICKED_QUANTITY"))
                  } else {
                    st.setString(4, x.getAs("CLICKED_QUANTITY").toString())
                  }
                } else {
                  st.setString(4, null)
                }
                if (isBatch) {
                  st.setTimestamp(5, x.getAs("DELIVERY_DATE_FROM"))
                } else {
                  var fdt = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                  st.setDate(5, fdt)
                }
                if (transds.keys.contains("DELIVERY_REFERENCE") && x.getAs("DELIVERY_REFERENCE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_REFERENCE"))) {
                  st.setString(6, x.getAs("DELIVERY_REFERENCE"))
                } else {
                  st.setString(6, null)
                }
                if (transds.keys.contains("COST") && x.getAs("COST") != null) {
                  if (isBatch) {
                    st.setBigDecimal(7, x.getAs("COST"))
                  } else {
                    st.setString(7, x.getAs("COST"))
                  }
                } else {
                  st.setString(7, null)
                }
                if (transds.keys.contains("DELIVERY_STATUS") && x.getAs("DELIVERY_STATUS") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_STATUS"))) {
                  st.setString(8, x.getAs("DELIVERY_STATUS"))
                } else {
                  st.setString(8, "DRAFT")
                }
                val curTs = Calendar.getInstance().getTime()
                val dt = new java.sql.Timestamp(curTs.getTime())
                st.setTimestamp(9, dt)
                st.setString(10, "-1")
                st.setTimestamp(11, dt)
                st.setString(12, "-1")
                st.setBigDecimal(13, x.getAs("ORG_ID"))
                st.setBigDecimal(14, x.getAs("TENANT_ID"))
                if (transds.keys.contains("ATTRIBUTE_CONTEXT") && x.getAs("ATTRIBUTE_CONTEXT") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE_CONTEXT"))) {
                  st.setString(15, x.getAs("ATTRIBUTE_CONTEXT"))
                } else {
                  st.setString(15, null)
                }
                if (transds.keys.contains("ATTRIBUTE1_D") && x.getAs("ATTRIBUTE1_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(16, x.getAs("ATTRIBUTE1_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE1_D"))))
                    st.setDate(16, d1)
                  }
                } else {
                  st.setDate(16, null)
                }
                if (transds.keys.contains("ATTRIBUTE2_D") && x.getAs("ATTRIBUTE2_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(17, x.getAs("ATTRIBUTE2_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE2_D"))))
                    st.setDate(17, d1)
                  }
                } else {
                  st.setDate(17, null)
                }
                if (transds.keys.contains("ATTRIBUTE3_D") && x.getAs("ATTRIBUTE3_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(18, x.getAs("ATTRIBUTE3_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE3_D"))))
                    st.setDate(18, d1)
                  }
                } else {
                  st.setDate(18, null)
                }
                if (transds.keys.contains("ATTRIBUTE4_D") && x.getAs("ATTRIBUTE4_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(19, x.getAs("ATTRIBUTE4_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE4_D"))))
                    st.setDate(19, d1)
                  }
                } else {
                  st.setDate(19, null)
                }
                if (transds.keys.contains("ATTRIBUTE5_D") && x.getAs("ATTRIBUTE5_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(20, x.getAs("ATTRIBUTE5_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE5_D"))))
                    st.setDate(20, d1)
                  }
                } else {
                  st.setDate(20, null)
                }
                if (transds.keys.contains("ATTRIBUTE1_N") && x.getAs("ATTRIBUTE1_N") != null) {
                  st.setString(21, x.getAs("ATTRIBUTE1_N").toString())
                } else {
                  st.setString(21, null)
                }
                if (transds.keys.contains("ATTRIBUTE2_N") && x.getAs("ATTRIBUTE2_N") != null) {
                  st.setString(22, x.getAs("ATTRIBUTE2_N").toString())
                } else {
                  st.setString(22, null)
                }
                if (transds.keys.contains("ATTRIBUTE3_N") && x.getAs("ATTRIBUTE3_N") != null) {
                  st.setString(23, x.getAs("ATTRIBUTE3_N").toString())
                } else {
                  st.setString(23, null)
                }
                if (transds.keys.contains("ATTRIBUTE4_N") && x.getAs("ATTRIBUTE4_N") != null) {
                  st.setString(24, x.getAs("ATTRIBUTE4_N").toString())
                } else {
                  st.setString(24, null)
                }
                if (transds.keys.contains("ATTRIBUTE5_N") && x.getAs("ATTRIBUTE5_N") != null) {
                  st.setString(25, x.getAs("ATTRIBUTE5_N").toString())
                } else {
                  st.setString(25, null)
                }
                if (transds.keys.contains("ATTRIBUTE1_V") && x.getAs("ATTRIBUTE1_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE1_V"))) {
                  st.setString(26, x.getAs("ATTRIBUTE1_V").toString())
                } else {
                  st.setString(26, null)
                }
                if (transds.keys.contains("ATTRIBUTE2_V") && x.getAs("ATTRIBUTE2_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE2_V"))) {
                  st.setString(27, x.getAs("ATTRIBUTE2_V").toString())
                } else {
                  st.setString(27, null)
                }
                if (transds.keys.contains("ATTRIBUTE3_V") && x.getAs("ATTRIBUTE3_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE3_V"))) {
                  st.setString(28, x.getAs("ATTRIBUTE3_V").toString())
                } else {
                  st.setString(28, null)
                }
                if (transds.keys.contains("ATTRIBUTE4_V") && x.getAs("ATTRIBUTE4_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE4_V"))) {
                  st.setString(29, x.getAs("ATTRIBUTE4_V").toString())
                } else {
                  st.setString(29, null)
                }
                if (transds.keys.contains("ATTRIBUTE5_V") && x.getAs("ATTRIBUTE5_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE5_V"))) {
                  st.setString(30, x.getAs("ATTRIBUTE5_V").toString())
                } else {
                  st.setString(30, null)
                }
                if (transds.keys.contains("ATTRIBUTE6_V") && x.getAs("ATTRIBUTE6_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE6_V"))) {
                  st.setString(31, x.getAs("ATTRIBUTE6_V").toString())
                } else {
                  st.setString(31, null)
                }
                if (transds.keys.contains("ATTRIBUTE7_V") && x.getAs("ATTRIBUTE7_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE7_V"))) {
                  st.setString(32, x.getAs("ATTRIBUTE7_V").toString())
                } else {
                  st.setString(32, null)
                }
                if (transds.keys.contains("ATTRIBUTE8_V") && x.getAs("ATTRIBUTE8_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE8_V"))) {
                  st.setString(33, x.getAs("ATTRIBUTE8_V").toString())
                } else {
                  st.setString(33, null)
                }
                if (transds.keys.contains("ATTRIBUTE9_V") && x.getAs("ATTRIBUTE9_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE9_V"))) {
                  st.setString(34, x.getAs("ATTRIBUTE9_V").toString())
                } else {
                  st.setString(34, null)
                }
                if (transds.keys.contains("ATTRIBUTE10_V") && x.getAs("ATTRIBUTE10_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE10_V"))) {
                  st.setString(35, x.getAs("ATTRIBUTE10_V").toString())
                } else {
                  st.setString(35, null)
                }
                if (transds.keys.contains("ATTRIBUTE11_V") && x.getAs("ATTRIBUTE11_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE11_V"))) {
                  st.setString(36, x.getAs("ATTRIBUTE11_V").toString())
                } else {
                  st.setString(36, null)
                }
                if (transds.keys.contains("ATTRIBUTE12_V") && x.getAs("ATTRIBUTE12_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE12_V"))) {
                  st.setString(37, x.getAs("ATTRIBUTE12_V").toString())
                } else {
                  st.setString(37, null)
                }
                if (transds.keys.contains("ATTRIBUTE13_V") && x.getAs("ATTRIBUTE13_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE13_V"))) {
                  st.setString(38, x.getAs("ATTRIBUTE13_V").toString())
                } else {
                  st.setString(38, null)
                }
                if (transds.keys.contains("ATTRIBUTE14_V") && x.getAs("ATTRIBUTE14_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE14_V"))) {
                  st.setString(39, x.getAs("ATTRIBUTE14_V").toString())
                } else {
                  st.setString(39, null)
                }
                if (transds.keys.contains("ATTRIBUTE15_V") && x.getAs("ATTRIBUTE15_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE15_V"))) {
                  st.setString(40, x.getAs("ATTRIBUTE15_V").toString())
                } else {
                  st.setString(40, null)
                }
                if (transds.keys.contains("DELIVERY_TYPE") && x.getAs("DELIVERY_TYPE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_TYPE"))) {
                  st.setString(41, x.getAs("DELIVERY_TYPE").toString())
                } else {
                  st.setString(41, null)
                }
                if (transds.keys.contains("MAKE_GOOD_QUANTITY") && x.getAs("MAKE_GOOD_QUANTITY") != null) {
                  if (isBatch) {
                    st.setBigDecimal(42, x.getAs("MAKE_GOOD_QUANTITY"))
                  } else {
                    st.setString(42, x.getAs("MAKE_GOOD_QUANTITY"))
                  }
                } else {
                  st.setString(42, null)
                }
                if (transds.keys.contains("BONUS_QUANTITY") && x.getAs("BONUS_QUANTITY") != null) {
                  if (isBatch) {
                    st.setBigDecimal(43, x.getAs("BONUS_QUANTITY"))
                  } else {
                    st.setString(43, x.getAs("BONUS_QUANTITY"))
                  }
                } else {
                  st.setString(43, null)
                }
                if (transds.keys.contains("REPORT_DATE") && x.getAs("REPORT_DATE") != null) {
                  var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("REPORT_DATE"))))
                  st.setDate(44, d1)
                } else {
                  st.setDate(44, null)
                }
                if (transds.keys.contains("DELIVERY_DATE_TO") && x.getAs("DELIVERY_DATE_TO") != null) {
                  var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_TO"))))
                  st.setDate(45, d1)
                } else {
                  st.setDate(45, null)
                }
                if (transds.keys.contains("LEGACY_FROM_DATE") && x.getAs("LEGACY_FROM_DATE") != null) {
                  var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_FROM_DATE"))))
                  st.setDate(46, d1)
                } else {
                  st.setDate(46, null)
                }
                if (transds.keys.contains("LEGACY_TO_DATE") && x.getAs("LEGACY_TO_DATE") != null) {
                  var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("LEGACY_TO_DATE"))))
                  st.setDate(47, d1)
                } else {
                  st.setDate(47, null)
                }
                if (x.getAs("ORDER_ID") != null) {
                  st.setBigDecimal(48, x.getAs("ORDER_ID"))
                } else {
                  st.setString(48, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE1") && x.getAs("PRICING_ATTRIBUTE1") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE1"))) {
                  st.setString(49, x.getAs("PRICING_ATTRIBUTE1").toString())
                } else {
                  st.setString(49, null)
                }
                if (transds.keys.contains("OVERAGE") && x.getAs("OVERAGE") != null) {
                  if (isBatch) {
                    st.setBigDecimal(50, x.getAs("OVERAGE"))
                  } else {
                    st.setDouble(50, x.getAs("OVERAGE"))
                  }
                } else {
                  st.setString(50, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE2") && x.getAs("PRICING_ATTRIBUTE2") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE2"))) {
                  st.setString(51, x.getAs("PRICING_ATTRIBUTE2").toString())
                } else {
                  st.setString(51, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE3") && x.getAs("PRICING_ATTRIBUTE3") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE3"))) {
                  st.setString(52, x.getAs("PRICING_ATTRIBUTE3").toString())
                } else {
                  st.setString(52, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE4") && x.getAs("PRICING_ATTRIBUTE4") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE4"))) {
                  st.setString(53, x.getAs("PRICING_ATTRIBUTE4").toString())
                } else {
                  st.setString(53, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE5") && x.getAs("PRICING_ATTRIBUTE5") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE5"))) {
                  st.setString(54, x.getAs("PRICING_ATTRIBUTE5").toString())
                } else {
                  st.setString(54, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE6") && x.getAs("PRICING_ATTRIBUTE6") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE6"))) {
                  st.setString(55, x.getAs("PRICING_ATTRIBUTE6").toString())
                } else {
                  st.setString(55, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE7") && x.getAs("PRICING_ATTRIBUTE7") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE7"))) {
                  st.setString(56, x.getAs("PRICING_ATTRIBUTE7").toString())
                } else {
                  st.setString(56, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE8") && x.getAs("PRICING_ATTRIBUTE8") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE8"))) {
                  st.setString(57, x.getAs("PRICING_ATTRIBUTE8").toString())
                } else {
                  st.setString(57, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE9") && x.getAs("PRICING_ATTRIBUTE9") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE9"))) {
                  st.setString(58, x.getAs("PRICING_ATTRIBUTE9").toString())
                } else {
                  st.setString(58, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE10") && x.getAs("PRICING_ATTRIBUTE10") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE10"))) {
                  st.setString(59, x.getAs("PRICING_ATTRIBUTE10").toString())
                } else {
                  st.setString(59, null)
                }
                if (transds.keys.contains("TRACKING_OPTIONS") && x.getAs("TRACKING_OPTIONS") != null && !"".equalsIgnoreCase(x.getAs("TRACKING_OPTIONS"))) {
                  st.setString(60, x.getAs("TRACKING_OPTIONS").toString())
                } else {
                  st.setString(60, null)
                }

                if (transds.keys.contains("PRICING_ATTRIBUTE11") && x.getAs("PRICING_ATTRIBUTE11") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE11"))) {
                  st.setString(61, x.getAs("PRICING_ATTRIBUTE11").toString())
                } else {
                  st.setString(61, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE12") && x.getAs("PRICING_ATTRIBUTE12") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE12"))) {
                  st.setString(62, x.getAs("PRICING_ATTRIBUTE12").toString())
                } else {
                  st.setString(62, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE13") && x.getAs("PRICING_ATTRIBUTE13") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE13"))) {
                  st.setString(63, x.getAs("PRICING_ATTRIBUTE13").toString())
                } else {
                  st.setString(63, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE14") && x.getAs("PRICING_ATTRIBUTE14") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE14"))) {
                  st.setString(64, x.getAs("PRICING_ATTRIBUTE14").toString())
                } else {
                  st.setString(64, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE15") && x.getAs("PRICING_ATTRIBUTE15") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE15"))) {
                  st.setString(65, x.getAs("PRICING_ATTRIBUTE15").toString())
                } else {
                  st.setString(65, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE16") && x.getAs("PRICING_ATTRIBUTE16") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE16"))) {
                  st.setString(66, x.getAs("PRICING_ATTRIBUTE16").toString())
                } else {
                  st.setString(66, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE17") && x.getAs("PRICING_ATTRIBUTE17") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE17"))) {
                  st.setString(67, x.getAs("PRICING_ATTRIBUTE17").toString())
                } else {
                  st.setString(67, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE18") && x.getAs("PRICING_ATTRIBUTE18") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE18"))) {
                  st.setString(68, x.getAs("PRICING_ATTRIBUTE18").toString())
                } else {
                  st.setString(68, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE19") && x.getAs("PRICING_ATTRIBUTE19") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE19"))) {
                  st.setString(69, x.getAs("PRICING_ATTRIBUTE19").toString())
                } else {
                  st.setString(69, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE20") && x.getAs("PRICING_ATTRIBUTE20") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE20"))) {
                  st.setString(70, x.getAs("PRICING_ATTRIBUTE20").toString())
                } else {
                  st.setString(70, null)
                }
                if (transds.keys.contains("PRICE") && x.getAs("PRICE") != null && !"".equalsIgnoreCase(x.getAs("PRICE"))) {
                  if (isBatch) {
                    st.setBigDecimal(71, x.getAs("PRICE"))
                  } else {
                    st.setString(71, x.getAs("PRICE"))
                  }
                } else {
                  st.setString(71, null)
                }
                if (transds.keys.contains("DELIVERY_PRICE") && x.getAs("DELIVERY_PRICE") != null && !"".equalsIgnoreCase(x.getAs("DELIVERY_PRICE"))) {
                  //var b = BigDecimal(x.getAs("DELIVERY_PRICE").toString())
                  //st.setString(72, b.setScale(2, BigDecimal.RoundingMode.HALF_UP).toString())
                  if (isBatch) {
                    st.setBigDecimal(72, x.getAs("DELIVERY_PRICE"))
                  } else {
                    st.setString(72, x.getAs("DELIVERY_PRICE").toString())
                  }
                }
                else if (standardPricing == "Y") {
                  st.setBigDecimal(72, x.getAs("DELIVERY_PRICE"))
                } else {
                  st.setString(72, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE21") && x.getAs("PRICING_ATTRIBUTE21") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE21"))) {
                  st.setString(73, x.getAs("PRICING_ATTRIBUTE21").toString())
                } else {
                  st.setString(73, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE22") && x.getAs("PRICING_ATTRIBUTE22") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE22"))) {
                  st.setString(74, x.getAs("PRICING_ATTRIBUTE22").toString())
                } else {
                  st.setString(74, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE23") && x.getAs("PRICING_ATTRIBUTE23") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE23"))) {
                  st.setString(75, x.getAs("PRICING_ATTRIBUTE23").toString())
                } else {
                  st.setString(75, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE24") && x.getAs("PRICING_ATTRIBUTE24") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE24"))) {
                  st.setString(76, x.getAs("PRICING_ATTRIBUTE24").toString())
                } else {
                  st.setString(76, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE25") && x.getAs("PRICING_ATTRIBUTE25") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE25"))) {
                  st.setString(77, x.getAs("PRICING_ATTRIBUTE25").toString())
                } else {
                  st.setString(77, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE26") && x.getAs("PRICING_ATTRIBUTE26") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE26"))) {
                  st.setString(78, x.getAs("PRICING_ATTRIBUTE26").toString())
                } else {
                  st.setString(78, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE27") && x.getAs("PRICING_ATTRIBUTE27") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE27"))) {
                  st.setString(79, x.getAs("PRICING_ATTRIBUTE27").toString())
                } else {
                  st.setString(79, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE28") && x.getAs("PRICING_ATTRIBUTE28") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE28"))) {
                  st.setString(80, x.getAs("PRICING_ATTRIBUTE28").toString())
                } else {
                  st.setString(80, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE29") && x.getAs("PRICING_ATTRIBUTE29") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE29"))) {
                  st.setString(81, x.getAs("PRICING_ATTRIBUTE29").toString())
                } else {
                  st.setString(81, null)
                }
                if (transds.keys.contains("PRICING_ATTRIBUTE30") && x.getAs("PRICING_ATTRIBUTE30") != null && !"".equalsIgnoreCase(x.getAs("PRICING_ATTRIBUTE30"))) {
                  st.setString(82, x.getAs("PRICING_ATTRIBUTE30").toString())
                } else {
                  st.setString(82, null)
                }
                if (transds.keys.contains("LEGAL_ENTITY_ID") && x.getAs("LEGAL_ENTITY_ID") != null && !"".equalsIgnoreCase(x.getAs("LEGAL_ENTITY_ID"))) {
                  st.setDouble(83, x.getAs("LEGAL_ENTITY_ID"))
                } else {
                  st.setString(83, null)
                }
                if (transds.keys.contains("UOM_CODE") && x.getAs("UOM_CODE") != null && !"".equalsIgnoreCase(x.getAs("UOM_CODE"))) {
                  st.setString(84, x.getAs("UOM_CODE").toString())
                } else {
                  st.setString(84, null)
                }
                if (transds.keys.contains("CURRENCY_CODE") && x.getAs("CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("CURRENCY_CODE"))) {
                  st.setString(85, x.getAs("CURRENCY_CODE").toString())
                } else {
                  st.setString(85, null)
                }
                if (transds.keys.contains("COMPONENT") && x.getAs("COMPONENT") != null && !"".equalsIgnoreCase(x.getAs("COMPONENT"))) {
                  st.setString(86, x.getAs("COMPONENT").toString())
                } else {
                  st.setString(86, null)
                }
                if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_NUMBER")
                  || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUST_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUST_ORIG_SYS_REF"))) {
                  st.setString(87, x.getAs("SELL_TO_CUST_ORIG_SYS_REF").toString())
                } else {
                  st.setString(87, null)
                }
                if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_NUMBER")
                  || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_ORIG_SYS_REF") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_ORIG_SYS_REF"))) {
                  st.setString(88, x.getAs("SELL_TO_SITE_ORIG_SYS_REF").toString())
                } else {
                  st.setString(88, null)
                }
                if (transds.keys.contains("REQUEST_ID") && x.getAs("REQUEST_ID") != null && !"".equalsIgnoreCase(x.getAs("REQUEST_ID"))) {
                  st.setDouble(89, x.getAs("REQUEST_ID"))
                } else {
                  st.setString(89, null)
                }
                if (transds.keys.contains("FIN_APP_ORG_ID") && x.getAs("FIN_APP_ORG_ID") != null) {
                  if (isBatch) {
                    st.setBigDecimal(90, x.getAs("FIN_APP_ORG_ID"))
                  } else {
                    st.setString(90, x.getAs("FIN_APP_ORG_ID"))
                  }
                } else {
                  st.setString(90, null)
                }
                st.setString(91, "OVERRIDE")
                if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_NUMBER")
                  || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_SITE_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_SITE_NUMBER"))) {
                  st.setString(92, x.getAs("SELL_TO_SITE_NUMBER").toString())
                } else {
                  st.setString(92, null)
                }
                if ((transds.keys.contains("SELL_TO_CUST_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_ORIG_SYS_REF")
                  || transds.keys.contains("SELL_TO_SITE_NUMBER")
                  || transds.keys.contains("SELL_TO_CUSTOMER_NUMBER")) && x.getAs("SELL_TO_CUSTOMER_NUMBER") != null && !"".equalsIgnoreCase(x.getAs("SELL_TO_CUSTOMER_NUMBER"))) {
                  st.setString(93, x.getAs("SELL_TO_CUSTOMER_NUMBER").toString())
                } else {
                  st.setString(93, null)
                }
                if (transds.keys.contains("ATTRIBUTE6_N") && x.getAs("ATTRIBUTE6_N") != null) {
                  st.setString(94, x.getAs("ATTRIBUTE6_N").toString())
                } else {
                  st.setString(94, null)
                }
                if (transds.keys.contains("ATTRIBUTE7_N") && x.getAs("ATTRIBUTE7_N") != null) {
                  st.setString(95, x.getAs("ATTRIBUTE7_N").toString())
                } else {
                  st.setString(95, null)
                }
                if (transds.keys.contains("ATTRIBUTE8_N") && x.getAs("ATTRIBUTE8_N") != null) {
                  st.setString(96, x.getAs("ATTRIBUTE8_N").toString())
                } else {
                  st.setString(96, null)
                }
                if (transds.keys.contains("ATTRIBUTE9_N") && x.getAs("ATTRIBUTE9_N") != null) {
                  st.setString(97, x.getAs("ATTRIBUTE9_N").toString())
                } else {
                  st.setString(97, null)
                }
                if (transds.keys.contains("ATTRIBUTE10_N") && x.getAs("ATTRIBUTE10_N") != null) {
                  st.setString(98, x.getAs("ATTRIBUTE10_N").toString())
                } else {
                  st.setString(98, null)
                }
                if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(99, x.getAs("ATTRIBUTE6_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                    st.setDate(99, d1)
                  }
                } else {
                  st.setDate(99, null)
                }
                if (transds.keys.contains("ATTRIBUTE7_D") && x.getAs("ATTRIBUTE7_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(100, x.getAs("ATTRIBUTE7_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE7_D"))))
                    st.setDate(100, d1)
                  }
                } else {
                  st.setDate(100, null)
                }
                if (transds.keys.contains("ATTRIBUTE8_D") && x.getAs("ATTRIBUTE8_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(101, x.getAs("ATTRIBUTE8_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE8_D"))))
                    st.setDate(101, d1)
                  }
                } else {
                  st.setDate(101, null)
                }
                if (transds.keys.contains("ATTRIBUTE9_D") && x.getAs("ATTRIBUTE9_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(102, x.getAs("ATTRIBUTE9_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE9_D"))))
                    st.setDate(102, d1)
                  }
                } else {
                  st.setDate(102, null)
                }
                if (transds.keys.contains("ATTRIBUTE10_D") && x.getAs("ATTRIBUTE10_D") != null) {
                  if (isBatch) {
                    st.setTimestamp(103, x.getAs("ATTRIBUTE10_D"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE10_D"))))
                    st.setDate(103, d1)
                  }
                } else {
                  st.setDate(103, null)
                }
                if (transds.keys.contains("ATTRIBUTE16_V") && x.getAs("ATTRIBUTE16_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE16_V"))) {
                  st.setString(104, x.getAs("ATTRIBUTE16_V").toString())
                } else {
                  st.setString(104, null)
                }
                if (transds.keys.contains("ATTRIBUTE17_V") && x.getAs("ATTRIBUTE17_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE17_V"))) {
                  st.setString(105, x.getAs("ATTRIBUTE17_V").toString())
                } else {
                  st.setString(105, null)
                }
                if (transds.keys.contains("ATTRIBUTE18_V") && x.getAs("ATTRIBUTE18_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE18_V"))) {
                  st.setString(106, x.getAs("ATTRIBUTE18_V").toString())
                } else {
                  st.setString(106, null)
                }
                if (transds.keys.contains("ATTRIBUTE19_V") && x.getAs("ATTRIBUTE19_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE19_V"))) {
                  st.setString(107, x.getAs("ATTRIBUTE19_V").toString())
                } else {
                  st.setString(107, null)
                }
                if (transds.keys.contains("ATTRIBUTE20_V") && x.getAs("ATTRIBUTE20_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE20_V"))) {
                  st.setString(108, x.getAs("ATTRIBUTE20_V").toString())
                } else {
                  st.setString(108, null)
                }
                if (transds.keys.contains("ATTRIBUTE21_V") && x.getAs("ATTRIBUTE21_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE21_V"))) {
                  st.setString(109, x.getAs("ATTRIBUTE21_V").toString())
                } else {
                  st.setString(109, null)
                }
                if (transds.keys.contains("ATTRIBUTE22_V") && x.getAs("ATTRIBUTE22_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE22_V"))) {
                  st.setString(110, x.getAs("ATTRIBUTE22_V").toString())
                } else {
                  st.setString(110, null)
                }
                if (transds.keys.contains("ATTRIBUTE23_V") && x.getAs("ATTRIBUTE23_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE23_V"))) {
                  st.setString(111, x.getAs("ATTRIBUTE23_V").toString())
                } else {
                  st.setString(111, null)
                }
                if (transds.keys.contains("ATTRIBUTE24_V") && x.getAs("ATTRIBUTE24_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE24_V"))) {
                  st.setString(112, x.getAs("ATTRIBUTE24_V").toString())
                } else {
                  st.setString(112, null)
                }
                if (transds.keys.contains("ATTRIBUTE25_V") && x.getAs("ATTRIBUTE25_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE25_V"))) {
                  st.setString(113, x.getAs("ATTRIBUTE25_V").toString())
                } else {
                  st.setString(113, null)
                }
                if (transds.keys.contains("ATTRIBUTE26_V") && x.getAs("ATTRIBUTE26_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE26_V"))) {
                  st.setString(114, x.getAs("ATTRIBUTE26_V").toString())
                } else {
                  st.setString(114, null)
                }
                if (transds.keys.contains("ATTRIBUTE27_V") && x.getAs("ATTRIBUTE27_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE27_V"))) {
                  st.setString(115, x.getAs("ATTRIBUTE27_V").toString())
                } else {
                  st.setString(115, null)
                }
                if (transds.keys.contains("ATTRIBUTE28_V") && x.getAs("ATTRIBUTE28_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE28_V"))) {
                  st.setString(116, x.getAs("ATTRIBUTE28_V").toString())
                } else {
                  st.setString(116, null)
                }
                if (transds.keys.contains("ATTRIBUTE29_V") && x.getAs("ATTRIBUTE29_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE29_V"))) {
                  st.setString(117, x.getAs("ATTRIBUTE29_V").toString())
                } else {
                  st.setString(117, null)
                }
                if (transds.keys.contains("ATTRIBUTE30_V") && x.getAs("ATTRIBUTE30_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE30_V"))) {
                  st.setString(118, x.getAs("ATTRIBUTE30_V").toString())
                } else {
                  st.setString(118, null)
                }
                if (transds.keys.contains("ATTRIBUTE31_V") && x.getAs("ATTRIBUTE31_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE31_V"))) {
                  st.setString(119, x.getAs("ATTRIBUTE31_V").toString())
                } else {
                  st.setString(119, null)
                }
                if (transds.keys.contains("ATTRIBUTE32_V") && x.getAs("ATTRIBUTE32_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE32_V"))) {
                  st.setString(120, x.getAs("ATTRIBUTE32_V").toString())
                } else {
                  st.setString(120, null)
                }
                if (transds.keys.contains("ATTRIBUTE33_V") && x.getAs("ATTRIBUTE33_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE33_V"))) {
                  st.setString(121, x.getAs("ATTRIBUTE33_V").toString())
                } else {
                  st.setString(121, null)
                }
                if (transds.keys.contains("ATTRIBUTE34_V") && x.getAs("ATTRIBUTE34_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE34_V"))) {
                  st.setString(122, x.getAs("ATTRIBUTE34_V").toString())
                } else {
                  st.setString(122, null)
                }
                if (transds.keys.contains("ATTRIBUTE35_V") && x.getAs("ATTRIBUTE35_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE35_V"))) {
                  st.setString(123, x.getAs("ATTRIBUTE35_V").toString())
                } else {
                  st.setString(123, null)
                }
                if (transds.keys.contains("ATTRIBUTE36_V") && x.getAs("ATTRIBUTE36_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE36_V"))) {
                  st.setString(124, x.getAs("ATTRIBUTE36_V").toString())
                } else {
                  st.setString(124, null)
                }
                if (transds.keys.contains("ATTRIBUTE37_V") && x.getAs("ATTRIBUTE37_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE37_V"))) {
                  st.setString(125, x.getAs("ATTRIBUTE37_V").toString())
                } else {
                  st.setString(125, null)
                }
                if (transds.keys.contains("ATTRIBUTE38_V") && x.getAs("ATTRIBUTE38_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE38_V"))) {
                  st.setString(126, x.getAs("ATTRIBUTE38_V").toString())
                } else {
                  st.setString(126, null)
                }
                if (transds.keys.contains("ATTRIBUTE39_V") && x.getAs("ATTRIBUTE39_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE39_V"))) {
                  st.setString(127, x.getAs("ATTRIBUTE39_V").toString())
                } else {
                  st.setString(127, null)
                }
                if (transds.keys.contains("ATTRIBUTE40_V") && x.getAs("ATTRIBUTE40_V") != null && !"".equalsIgnoreCase(x.getAs("ATTRIBUTE40_V"))) {
                  st.setString(128, x.getAs("ATTRIBUTE40_V").toString())
                } else {
                  st.setString(128, null)
                }
                st.setString(129, lit(jobConcReqId).toString())
                if (transds.keys.contains("SUPPLIER_SITE_ID") && x.getAs("SUPPLIER_SITE_ID") != null && !"".equalsIgnoreCase(x.getAs("SUPPLIER_SITE_ID").toString())) {
                  st.setString(130, x.getAs("SUPPLIER_SITE_ID").toString())
                } else {
                  st.setString(130, null)
                }
                if (transds.keys.contains("SOURCE") && x.getAs("SOURCE") != null && !"".equalsIgnoreCase(x.getAs("SOURCE"))) {
                  st.setString(131, sourceds.getOrElse(x.getAs("SOURCE"), null))
                } else {
                  st.setString(131, null)
                }
                if (transds.keys.contains("CREATIVE_IDENTIFIER") && x.getAs("CREATIVE_IDENTIFIER") != null && !"".equalsIgnoreCase(x.getAs("CREATIVE_IDENTIFIER"))) {
                  if (isBatch) {
                    st.setBigDecimal(132, x.getAs("CREATIVE_IDENTIFIER"))
                  } else {
                    st.setString(132, x.getAs("CREATIVE_IDENTIFIER"))
                  }
                } else {
                  st.setString(132, null)
                }
                if (transds.keys.contains("CREATIVE_NAME") && x.getAs("CREATIVE_NAME") != null && !"".equalsIgnoreCase(x.getAs("CREATIVE_NAME"))) {
                  st.setString(133, x.getAs("CREATIVE_NAME"))
                } else {
                  st.setString(133, null)
                }
                if (transds.keys.contains("ADVERTISER") && x.getAs("ADVERTISER") != null && !"".equalsIgnoreCase(x.getAs("ADVERTISER"))) {
                  st.setString(134, x.getAs("ADVERTISER"))
                } else {
                  st.setString(134, null)
                }
                if (transds.keys.contains("CAMPAIGN_NAME") && x.getAs("CAMPAIGN_NAME") != null && !"".equalsIgnoreCase(x.getAs("CAMPAIGN_NAME"))) {
                  st.setString(135, x.getAs("CAMPAIGN_NAME"))
                } else {
                  st.setString(135, null)
                }
                if (transds.keys.contains("CAMPAIGN_IDENTIFIER") && x.getAs("CAMPAIGN_IDENTIFIER") != null) {
                  if (isBatch) {
                    st.setBigDecimal(136, x.getAs("CAMPAIGN_IDENTIFIER"))
                  } else {
                    st.setString(136, x.getAs("CAMPAIGN_IDENTIFIER"))
                  }
                } else {
                  st.setString(136, null)
                }
                if (transds.keys.contains("PAY_BU_NAME") && x.getAs("PAY_BU_ID") != null && !"".equalsIgnoreCase(x.getAs("PAY_BU_ID").toString())) {
                  st.setString(137, x.getAs("PAY_BU_ID").toString())
                } else {
                  st.setString(137, null)
                }
                if (transds.keys.contains("PAY_CURRENCY") && x.getAs("PAY_CURRENCY_CODE") != null && !"".equalsIgnoreCase(x.getAs("PAY_CURRENCY_CODE").toString())) {
                  st.setString(138, x.getAs("PAY_CURRENCY_CODE").toString())
                } else {
                  st.setString(138, null)
                }
                if (transds.keys.contains("BILL_AMOUNT") && x.getAs("BILL_AMOUNT") != null) {
                  if (isBatch) {
                    st.setBigDecimal(139, x.getAs("BILL_AMOUNT"))
                  } else {
                    st.setString(139, x.getAs("BILL_AMOUNT").toString())
                  }
                } else if (standardPricing == "Y") {
                  st.setBigDecimal(139, x.getAs("BILL_AMOUNT"))
                } else {
                  st.setString(139, null)
                }
                if (transds.keys.contains("PAYABLE_AMT") && x.getAs("PAYABLE_AMT") != null) {
                  if (isBatch) {
                    st.setBigDecimal(140, x.getAs("PAYABLE_AMT"))
                  } else {
                    st.setString(140, x.getAs("PAYABLE_AMT").toString())
                  }
                } else {
                  st.setString(140, null)
                }
                if (cols.contains("PRICE_OVERRIDE") && x.getAs("PRICE_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("PRICE_OVERRIDE").toString())) {
                  st.setString(141, x.getAs("PRICE_OVERRIDE").toString())
                } else if (standardPricing == "Y") {
                  st.setString(141, x.getAs("PRICE_OVERRIDE"))
                } else {
                  st.setString(141, null)
                }
                if (cols.contains("COST_OVERRIDE") && x.getAs("COST_OVERRIDE") != null && !"".equalsIgnoreCase(x.getAs("COST_OVERRIDE").toString())) {
                  st.setString(142, x.getAs("COST_OVERRIDE").toString())
                } else {
                  st.setString(142, null)
                }
                if (cols.contains("PRICED_QUANTITY") && x.getAs("PRICED_QUANTITY") != null) {
                  if (isBatch) {
                    st.setBigDecimal(143, x.getAs("PRICED_QUANTITY"))
                  } else {
                    st.setString(143, x.getAs("PRICED_QUANTITY"))
                  }
                } else if (standardPricing == "Y") {
                  st.setBigDecimal(143, x.getAs("PRICED_QUANTITY"))
                } else {
                  st.setString(143, null)
                }

                if (cols.contains("USER_PRICED_FLAG") && x.getAs("USER_PRICED_FLAG") != null) {
                st.setString(144, x.getAs("USER_PRICED_FLAG").toString())
                } else {
                  st.setString(144, null)
                }
                st.setString(145, x.getAs("USER_COSTED_FLAG").toString())
                if (cols.contains("PRICED_DATE") && x.getAs("PRICED_DATE") != null && !"".equalsIgnoreCase(x.getAs("PRICED_DATE"))) {
                  st.setDate(146, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("PRICED_DATE")))))
                }
                else if (standardPricing == "Y") {
                  st.setDate(146, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("PRICED_DATE")))))
                } else {
                  st.setString(146, null)
                }
                if (cols.contains("COSTED_DATE") && x.getAs("COSTED_DATE") != null && !"".equalsIgnoreCase(x.getAs("COSTED_DATE"))) {
                  st.setDate(147, java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("COSTED_DATE")))))
                } else {
                  st.setString(147, null)
                }
                st.setString(148, lit(jobConcReqId).toString())
                if (transds.keys.contains("SUPPLIER") && x.getAs("SUPPLIER_ID") != null && !"".equalsIgnoreCase(x.getAs("SUPPLIER_ID").toString())) {
                  st.setString(149, x.getAs("SUPPLIER_ID").toString())
                } else {
                  st.setString(149, null)
                }
                if (cols.contains("ASSET_SERIAL_NUMBER") && x.getAs("ASSET_SERIAL_NUMBER") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_SERIAL_NUMBER"))) {
                  st.setString(150, x.getAs("ASSET_SERIAL_NUMBER"))
                } else {
                  st.setString(150, null)
                }
                if (cols.contains("ASSET_TXN_NO") && x.getAs("ASSET_TXN_NO") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_TXN_NO"))) {
                  st.setString(151, x.getAs("ASSET_TXN_NO"))
                } else {
                  st.setString(151, null)
                }
                if (cols.contains("ASSET_BOOKING_REF_NO") && x.getAs("ASSET_BOOKING_REF_NO") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_BOOKING_REF_NO"))) {
                  st.setString(152, x.getAs("ASSET_BOOKING_REF_NO"))
                } else {
                  st.setString(152, null)
                }
                if (cols.contains("ASSET_ASSET_TYPE") && x.getAs("ASSET_ASSET_TYPE") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_ASSET_TYPE"))) {
                  st.setString(153, x.getAs("ASSET_ASSET_TYPE"))
                } else {
                  st.setString(153, null)
                }
                if (transds.keys.contains("ASSET_START_DATE") && x.getAs("ASSET_START_DATE") != null) {
                  if (isBatch) {
                    st.setTimestamp(154, x.getAs("ASSET_START_DATE"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_START_DATE"))))
                    st.setDate(154, d1)
                  }
                } else {
                  st.setDate(154, null)
                }
                if (transds.keys.contains("ASSET_END_DATE") && x.getAs("ASSET_END_DATE") != null) {
                  if (isBatch) {
                    st.setTimestamp(155, x.getAs("ASSET_END_DATE"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ASSET_END_DATE"))))
                    st.setDate(155, d1)
                  }
                } else {
                  st.setDate(155, null)
                }
                if (cols.contains("ASSET_CHKOUT_LOCATION") && x.getAs("ASSET_CHKOUT_LOCATION") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_CHKOUT_LOCATION"))) {
                  st.setString(156, x.getAs("ASSET_CHKOUT_LOCATION"))
                } else {
                  st.setString(156, null)
                }
                if (revEventFlag == "Y") {
                  st.setString(157, "Y")
                } else {
                  st.setString(157, "N")
                }
                if (cols.contains("ASSET_NUMBER") && x.getAs("ASSET_NUMBER") != null &&
                  !"".equalsIgnoreCase(x.getAs("ASSET_NUMBER"))) {
                  st.setString(158, x.getAs("ASSET_NUMBER"))
                } else {
                  st.setString(158, null)
                }
                if (cols.contains("COST_LINE_TYPE") && x.getAs("COST_LINE_TYPE") != null &&
                  !"".equalsIgnoreCase(x.getAs("COST_LINE_TYPE"))) {
                  st.setString(159, costLineTypeds(x.getAs("COST_LINE_TYPE")))

                }  else {

                    st.setString(159, "ACTUALS")
                  }

                if (cols.contains("COST_COMPONENT_NAME") && x.getAs("COST_COMPONENT_NAME") != null &&
                  !"".equalsIgnoreCase(x.getAs("COST_COMPONENT_NAME"))) {
                  st.setString(160, x.getAs("COST_COMPONENT_NAME"))
                } else {
                  if (costMgtFlag == "Yes") {
                    st.setString(160, defaultCC.toString())
                  } else {
                    st.setString(160, null)
                  }
                }
                if (cols.contains("EXCHANGE_RATE") && x.getAs("EXCHANGE_RATE") != null &&
                  !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE"))) {
                  st.setString(161, x.getAs("EXCHANGE_RATE"))
                } else {
                  if (costMgtFlag == "Yes") {
                    st.setString(161, "1")
                  } else {
                    st.setString(161, null)
                  }
                }
                if (cols.contains("COST_REFRESH_FLAG") && x.getAs("COST_REFRESH_FLAG") != null &&
                  !"".equalsIgnoreCase(x.getAs("COST_REFRESH_FLAG"))) {
                  st.setString(162, x.getAs("COST_REFRESH_FLAG"))
                } else {
                  if (costMgtFlag == "Yes") {
                    st.setString(162, "Y")
                  } else {
                    st.setString(162, null)
                  }
                }
                if (cols.contains("COST_TRANS_CURRENCY_CODE") && x.getAs("COST_TRANS_CURRENCY_CODE") != null &&
                  !"".equalsIgnoreCase(x.getAs("COST_TRANS_CURRENCY_CODE"))) {
                  st.setString(163, x.getAs("COST_TRANS_CURRENCY_CODE"))
                } else {
                  if (costMgtFlag == "Yes") {
                    st.setString(163, "USD")
                  } else {
                    st.setString(163, null)
                  }
                }
                if (cols.contains("EXCHANGE_RATE_DATE") && x.getAs("EXCHANGE_RATE_DATE") != null &&
                  !"".equalsIgnoreCase(x.getAs("EXCHANGE_RATE_DATE"))) {
                  if (isBatch) {
                    st.setTimestamp(164, x.getAs("EXCHANGE_RATE_DATE"))
                  } else {
                    var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("EXCHANGE_RATE_DATE"))))
                    st.setDate(164, d1)
                  }
                } else {
                  if (transds.keys.contains("ATTRIBUTE6_D") && x.getAs("ATTRIBUTE6_D") != null) {
                    if (isBatch) {
                      st.setTimestamp(164, x.getAs("ATTRIBUTE6_D"))
                    } else {
                      var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("ATTRIBUTE6_D"))))
                      st.setDate(164, d1)
                    }
                  } else {
                    if (costMgtFlag == "Yes") {
                      if (isBatch) {
                        st.setTimestamp(164, x.getAs("DELIVERY_DATE_FROM"))
                      } else {
                        var d1 = java.sql.Date.valueOf(curFormat.format(dtFormat.parse(x.getAs("DELIVERY_DATE_FROM"))))
                        st.setDate(164, d1)
                      }
                    } else {
                      st.setString(164, null)
                    }

                  }
                }
                if (cols.contains("REVENUE_LINE_TYPE") && x.getAs("REVENUE_LINE_TYPE") != null &&
                  !"".equalsIgnoreCase(x.getAs("REVENUE_LINE_TYPE"))) {
                  st.setString(165, costLineTypeds(x.getAs("REVENUE_LINE_TYPE")))
                } else if ( revAccrFlag == "N") {
                    st.setString(165, "ACTUALS")
                  } else if (revAccrFlag == "Y" && (deliver_status == "DRAFT" || deliver_status =="PENDING")) {
                  st.setString(165, "ACCRUALS")
                }
                else {
                    st.setString(165, null)
                  }
                if (standardPricing == "Y") {
                  st.setString(166, x.getAs("PRICING_RULE_ID"))
                } else {
                  st.setString(166, null)
                }
                st.addBatch();
                j = j + 1
              }
              st.executeBatch()
              dbc.commit()
              i = i + 1
            }
            dbc.close()
          }
        } catch {
          case ex: Exception => {
            println("Exception Stack Trace: " + ex.printStackTrace())
            //println("Exception String: " + ex.toString())
            jobStatusMsg = "Something went wrong during the program. Please check with the Support Team"
            jobStatus = false
          }
        }
        //  update success count and error count
        //updCoreConc(dbHost, dbUserName, dbPassword, successCount, errorCount, logFileName, jobConcReqId)
        coreConcUpd(dbObj, successCount, errorCount)
        println("Step 21 " + Calendar.getInstance().getTime())
        //------------------------------------------- Get Storage Container Deatils----------------------------------------------
        val edfCols = edf.columns.toList
        val edfScols = edfCols.last :: edfCols.dropRight(1)
        val errDF = edf.select(edfScols.head, edfScols.tail: _*)
        errDF.show(false)
        genLogFile(jobConcReqId: Long, dbObj: DBObj, totalCount: Integer, successCount: Integer, errorCount: Integer, errDF: DataFrame, logFileName, outFileName)
        if (jobStatusMsg.toUpperCase == "SUCCESS") {
          if (totalCount > 0) {
            if (successCount == 0) jobStatusMsg = "Error"
            else if (errorCount > 0) jobStatusMsg = "Warning"
          }
        }
        /*val storageQuery =
          s"""(SELECT suc.identity_domain,scc.container_url,suc.user_name,suc.password,scc.container
                                FROM storage_user_credentials suc,storage_container_credentials scc, core_concurrent_programs ccp
                               WHERE ccp.storage_container = suc.container
                                 AND ccp.storage_container = scc.container
                                 AND ccp.concurrent_program_name = 'DELIVERIES_UPLOAD'
                              ) storage """

        var connDB = new HashMap[String, String]
        connDB.put("driver", "oracle.jdbc.OracleDriver");
        connDB.put("url", dbHost);
        connDB.put("dbtable", storageQuery);
        connDB.put("numPartitions", "100");
        connDB.put("fetchsize", "100000")
        connDB.put("user", dbUserName)
        connDB.put("password", dbPassword)

        val stgDF = spark.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
        stgDF.cache()

        val containerService = stgDF.select("identity_domain").collectAsList().get(0).getString(0)
        val containerUserName = stgDF.select("user_name").collectAsList().get(0).getString(0)
        val containerPassword = stgDF.select("password").collectAsList().get(0).getString(0)
        val containerServiceURL = stgDF.select("container_url").collectAsList().get(0).getString(0)
        var container = stgDF.select("container").collectAsList().get(0).getString(0)
        val r = """.*\.csv""".r
        var myConfig = new CloudStorageConfig();
        myConfig.setServiceName(containerService)
          .setUsername(containerUserName)
          .setPassword(containerPassword.toCharArray())
        try {
          myConfig.setServiceUrl(containerServiceURL)
        } catch {
          case ex: Exception => {
            println("Exception" + ex.printStackTrace())
          }
        }
        var myConnection = CloudStorageFactory.getStorage(myConfig);
        val edfCols = edf.columns.toList
        val edfScols = edfCols.last :: edfCols.dropRight(1)
        val errDF = edf.select(edfScols.head, edfScols.tail: _*)
        errDF.show(false)
        if (!errDF.head(1).isEmpty) {
          errDF.coalesce(1).write.format("com.databricks.spark.csv")
            .option("header", "true")
            .option("batchsize", "60000")
            .mode("overwrite").save(s"/tmp/${jobConcReqId}/log")

          val path = s"/dbfs/tmp/${jobConcReqId}/log/"

          val part_file = new java.io.File(path).listFiles.toList filter { s => r.findFirstIn(s.toString).isDefined }
          val file = part_file.head

          println(dbutils.fs.cp("file:" + file, s"file:/dbfs/tmp/${jobConcReqId}/logFile.csv"))

          println("write to cloud storage containerUserName " + containerUserName)
          println("write to cloud storage containerService " + containerService + " containerServiceURL " + containerServiceURL)

          println("done creation of cloud storage config ")

          println("done myConnection of cloud storage config ")
          try {
            var fis = new BufferedInputStream(new FileInputStream(s"/dbfs/tmp/${jobConcReqId}/logFile.csv"))
            println("done BufferedInputStream of cloud storage config ")
            myConnection.storeObject(container, logFileName, "text/csv", fis);
            println("done storeObject to cloud storage config ")
            fis.close();
          } catch {
            case ex: Exception => {
              println("Exception" + ex.printStackTrace())
            }
          }

          if ("SFTP".equals(importType)) {
            val sftpObject = getSFTPObject(dbObject, parentReqObject.endPoint)
            val sftpClient = new SFTPClient(null, sftpObject.sftpUserName, sftpObject.sftpPassword, sftpObject.sftpHost, sftpObject.sftpPort.intValue)
            upload(s"/dbfs/tmp/${jobConcReqId}/logFile.csv", sftpObject.sftpFilePath + "/" + parentReqObject.logFileName, sftpClient)
          }
        }

        println("end of log file write to cloud storage")

        val schema = StructType(StructField("jobId", StringType, true) :: StructField("process", StringType, true)
          :: StructField("processId", StringType, true) :: StructField("status", StringType, true)
          :: StructField("type", StringType, true) :: StructField("logFileName", StringType, true)
          :: StructField("message", StringType, true) :: StructField("totalcount", StringType, true)
          :: StructField("successcount", StringType, true) :: StructField("errorcount", StringType, true)
          :: Nil)


        if (jobStatusMsg.toUpperCase == "SUCCESS") {
          if (totalCount > 0) {
            if (successCount == 0) jobStatusMsg = "Error"
            else if (errorCount > 0) jobStatusMsg = "Warning"
          }
        }

        var rw = Seq(Row(lit(jobConcReqId).toString(), "Spark Processor", lit(jobConcReqId).toString(), lit(jobStatus).toString(), "Inbound", lit(logFileName).toString(), lit(jobStatusMsg).toString(), lit(totalCount).toString(), lit(successCount).toString(), lit(errorCount).toString()))

        val logdf = sqlContext.createDataFrame(
          spark.sparkContext.parallelize(rw),
          schema)

        logdf.coalesce(1).write.format("com.databricks.spark.csv")
          .option("header", "true")
          .option("batchsize", "60000")
          .mode("overwrite").save(s"/tmp/${jobConcReqId}/out")

        val path2 = s"/dbfs/tmp/${jobConcReqId}/out/"

        val part_files = new java.io.File(path2).listFiles.toArray filter { s => r.findFirstIn(s.toString).isDefined }
        val file2 = part_files.head

        println(dbutils.fs.cp("file:" + file2, s"file:/dbfs/tmp/${jobConcReqId}/outFile.csv"))

        try {
          var fis = new BufferedInputStream(new FileInputStream(s"/dbfs/tmp/${jobConcReqId}/outFile.csv"))
          println("done BufferedInputStream of cloud storage config ")
          myConnection.storeObject(container, outFileName, "text/csv", fis);
          println("done storeObject to cloud storage config ")
          fis.close();
        } catch {
          case ex: Exception => {
            println("Exception" + ex.printStackTrace())
          }
        }

        println("end of out file write to cloud storage")
        println("Step 22 " + Calendar.getInstance().getTime())
        println(url)
        val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
        println("Deleting local Input/Out/Log files: " + delStatus)*/
        /*val adorbCallBackObject = new AdorbCallBackObject(jobConcReqId, jobStatus, jobStatusMsg, totalCount, successCount, errorCount)
        executeAdorbCallbackPOST(adorbCallBackObject, url)*/

        auth = utility.getAuthentication(dbHost, conn.value, spark)
        val CallBackObject = RecVueCallBackObj(jobConcReqId, jobStatus, jobStatusMsg, totalCount, successCount, errorCount)
        utility.execCallbackPOST(CallBackObject, url, getTokenUrl, auth)
      }
    else {
        val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
        println("Deleting local Input/Out/Log files: " + delStatus)
        /*updCoreConc(dbHost, dbUserName, dbPassword, successCount, errorCount, logFileName, jobConcReqId)
        val adorbCallBackObject1 = new AdorbCallBackObject(jobConcReqId, true, "The input file is empty", totalCount, successCount, errorCount)
        executeAdorbCallbackPOST(adorbCallBackObject1, url)*/
        coreConcUpd(dbObj, successCount, errorCount)
        auth = utility.getAuthentication(dbHost, conn.value, spark)
        val CallBackObject1 = RecVueCallBackObj(jobConcReqId, true, "The input file is empty", totalCount, successCount, errorCount)
        utility.execCallbackPOST(CallBackObject1, url, getTokenUrl, auth)
      }
    } catch {
      case ex: Exception => {
        println("Exception Stack Trace: " + ex.printStackTrace())
        //println("Exception String: " + ex.toString())
        jobStatusMsg = "Program failed with exception: " + ex.getMessage
        jobStatus = false
        val logSchema = StructType(StructField("jobId", StringType, true) :: StructField("process", StringType, true)
          :: StructField("status", StringType, true) :: StructField("message", StringType, true) :: Nil)
        var errorLog = Seq(Row(lit(jobConcReqId).toString(), "Spark Processor", lit(jobStatus).toString(), lit(jobStatusMsg).toString()))
        val errorLogDF = sqlContext.createDataFrame(errorLog, logSchema)

        if (!errorLogDF.head(1).isEmpty && null != logFileName) {
          var reqId = jobConcReqId
          errorLogDF
            .coalesce(1)
            .write
            .format("com.databricks.spark.csv")
            .option("header", "true")
            .option("batchsize", "60000")
            .mode("overwrite")
            .save(s"/tmp/${reqId}/log")

          val logPath = s"/dbfs/tmp/${reqId}/log/"
          val r = """.*\.csv""".r
          val logPartFile = new java.io.File(logPath).listFiles.toList filter { s =>
            r.findFirstIn(s.toString).isDefined
          }
          val logFile = logPartFile.head
          println(
            s"${jobConcReqId} - Renaming log part file to log file: " + dbutils.fs
              .cp("file:" + logFile, s"file:/dbfs/tmp/${reqId}/logFile.csv")
          )
          //val logFileObj = new BufferedInputStream(new FileInputStream(s"/dbfs/tmp/${jobConcReqId}/logFile.csv"))
          val dbfsLogPath = s"dbfs:/tmp/${reqId}/logFile.csv"
          val fileSize = dbutils.fs.ls(dbfsLogPath).head.size
          val logInputStream: InputStream = sc.binaryFiles(dbfsLogPath).first()._2.open()

          println(s"${jobConcReqId} - Uploading log file to Cloud")
          //myConnection.storeObject(container, logFileName, "text/csv", logFileObj)
          uploadFileToObjectStorage(dbKey, logInputStream, logFileName, fileSize)
          //logFileObj.close()
          println(s"${jobConcReqId} - Uploaded log file to Cloud")
        }
        /*    val storageQuery =
          s"""(SELECT suc.identity_domain,scc.container_url,suc.user_name,suc.password,scc.container
                                FROM storage_user_credentials suc,storage_container_credentials scc, core_concurrent_programs ccp
                               WHERE ccp.storage_container = suc.container
                                 AND ccp.storage_container = scc.container
                                 AND ccp.concurrent_program_name = 'DELIVERIES_UPLOAD'
                              ) storage """

        var connDB = new HashMap[String, String]
        connDB.put("driver", "oracle.jdbc.OracleDriver");
        connDB.put("url", dbHost);
        connDB.put("dbtable", storageQuery);
        connDB.put("numPartitions", "100");
        connDB.put("fetchsize", "100000")
        connDB.put("user", dbUserName)
        connDB.put("password", dbPassword)

        val stgDF = spark.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
        stgDF.cache()

        val containerService = stgDF.select("identity_domain").collectAsList().get(0).getString(0)
        val containerUserName = stgDF.select("user_name").collectAsList().get(0).getString(0)
        val containerPassword = stgDF.select("password").collectAsList().get(0).getString(0)
        val containerServiceURL = stgDF.select("container_url").collectAsList().get(0).getString(0)
        var container = stgDF.select("container").collectAsList().get(0).getString(0)
        val r = """.*\.csv""".r
        var myConfig = new CloudStorageConfig();
        myConfig.setServiceName(containerService)
          .setUsername(containerUserName)
          .setPassword(containerPassword.toCharArray())
        try {
          myConfig.setServiceUrl(containerServiceURL)
        } catch {
          case ex: Exception => {
            println("Exception" + ex.printStackTrace())
          }
        }
        var myConnection = CloudStorageFactory.getStorage(myConfig);
        //if (!errorLogDF.head(1).isEmpty) {
        errorLogDF.coalesce(1).write.format("com.databricks.spark.csv")
          .option("header", "true")
          .option("batchsize", "60000")
          .mode("overwrite").save(s"/tmp/${jobConcReqId}/log")

        val path = s"/dbfs/tmp/${jobConcReqId}/log/"

        val part_file = new java.io.File(path).listFiles.toArray filter { s => r.findFirstIn(s.toString).isDefined }
        val file = part_file.head

        println(dbutils.fs.cp("file:" + file, s"file:/dbfs/tmp/${jobConcReqId}/logFile.csv"))

        println("write to cloud storage containerUserName " + containerUserName)
        println("write to cloud storage containerService " + containerService + " containerServiceURL " + containerServiceURL)
        try {
          var fis = new BufferedInputStream(new FileInputStream(s"/dbfs/tmp/${jobConcReqId}/logFile.csv"))
          println("done BufferedInputStream of cloud storage config ")
          myConnection.storeObject(container, logFileName, "text/csv", fis)
          println("done storeObject to cloud storage config ")
          fis.close();
        } catch {
          case ex: Exception => {
            println("Exception" + ex.printStackTrace())
          }
        }
        //}
        println(url)
        val delStatus = dbutils.fs.rm(s"dbfs:/tmp/${jobConcReqId}/", true)
        println("Deleting local Input/Out/Log files: " + delStatus)
*/
        /*val adorbCallBackObject = new AdorbCallBackObject(jobConcReqId, jobStatus, jobStatusMsg, totalCount, successCount, errorCount)
        executeAdorbCallbackPOST(adorbCallBackObject, url)*/
        auth = utility.getAuthentication(dbHost, conn.value, spark)
        val CallBackObject = RecVueCallBackObj(jobConcReqId, jobStatus, jobStatusMsg, totalCount, successCount, errorCount)
        utility.execCallbackPOST(CallBackObject, url, getTokenUrl, auth)
      }
    }
  }

  /**
   * this method is used to upload the file to SFTP
   */
  def upload(source: String, target: String, sftpClient: SFTPClient) {
    println("Uploading " + source + " in " + target)
    sftpClient.copyToFTP(source, target)
  }

  /**
   * Call Adorb post job execution
   */
  def executeAdorbCallbackPOST(adorbCallBackObject: AdorbCallBackObject, url: String): String = {
    println(adorbCallBackObject)
    // convert it to a JSON string
    val adorbCallBackRequestAsJson = new Gson().toJson(adorbCallBackObject)
    println("getRestContentFromPOST-" + adorbCallBackRequestAsJson)
    val httpclient: CloseableHttpClient = httpClientFactoryNew
    // create an HttpPost object
    val post = new HttpPost(url)
    // set the Content-type
    post.setHeader("Content-type", "application/json")
    // add the JSON as a StringEntity
    post.setEntity(new StringEntity(adorbCallBackRequestAsJson))
    println("Executing request body: " + post.toString);
    try {
      // send the post request
      val response = httpclient.execute(post)
      //println("--- HEADERS ---")
      response.getAllHeaders.foreach(arg => println(arg))
      val entity = EntityUtils.toString(response.getEntity())
      //println(entity)
    } catch {
      case ex: Exception => {
        println("Could not connect to Adorb:" + ex.printStackTrace())
      }
    }
    return ""
  }

  /**
   * this method
   */
  def httpClientFactoryNew(): CloseableHttpClient = {
    println("Inside httpClientFactoryNew ver5")
    val properties = System.getProperties()
    // properties put ("javax.net.debug", "all")
    properties put("jdk.tls.client.protocols", "TLSv1,TLSv1.1,TLSv1.2")
    val sslContext = SSLContextBuilder.create()
      .loadTrustMaterial(null, new TrustStrategy() {
        def isTrusted(chain: Array[X509Certificate], authType: String): Boolean = {
          return true
        }
      })
      .build()
    val acceptedTLSver = Array("TLSv1", "TLSv1.1", "TLSv1.2")
    val connectionFactory = new SSLConnectionSocketFactory(sslContext, acceptedTLSver, null, new NoopHostnameVerifier())
    println("Inside httpClientFactoryNew before calling httpClients custom")
    HttpClients
      .custom()
      .setSSLSocketFactory(connectionFactory)
      .build()
  }

  /**
   * Get filename from filePath
   */
  def getFileName(sftpFilePath: String): String = {
    println("getFileName for " + sftpFilePath)
    var content = ""
    content = org.apache.commons.io.FilenameUtils.getName(sftpFilePath);
    println("getFileName content " + content)
    return content
  }

  def getLogFileName(dbObject: DBObject, jobConcReqId: Long): ParentReqObject = {
    println("Job ID:" + jobConcReqId)
    var filename: String = ""
    var outfilename: String = ""
    var endPoint: String = null
    var parentReqObject: ParentReqObject = null
    try {
      val storageQuery = s"""(SELECT TO_CHAR(REQUEST_ID) REQUEST_ID FROM CORE_CONCURRENT_REQUESTS WHERE REQUEST_ID = """ + jobConcReqId + """ ) request """
      var connDB = new HashMap[String, String]
      connDB.put("driver", "oracle.jdbc.OracleDriver");
      connDB.put("url", dbObject.dbUrl);
      connDB.put("dbtable", storageQuery);
      connDB.put("user", dbObject.dbUserName)
      connDB.put("password", dbObject.dbPassword)
      val coreConqDF = dbObject.sqlContext.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
      //coreConqDF.cache()
      if (coreConqDF != null) {
        println("Able to read core concurrent requests table")
        val parentReqIdStr = coreConqDF.select("REQUEST_ID").collectAsList().get(0).getString(0)

        println("parentReqIdStr:" + parentReqIdStr)
        if (parentReqIdStr != null) {
          var parentReqId: Long = parentReqIdStr.toInt
          val prrequest =
            s"""(SELECT LOG_STORAGE_FILE_NAME, ARGUMENT21 , OUT_STORAGE_FILE_NAME FROM CORE_CONCURRENT_REQUESTS
                               WHERE REQUEST_ID = """ + parentReqId +
              """ ) prrequest """
          var connDB = new HashMap[String, String]
          connDB.put("driver", "oracle.jdbc.OracleDriver");
          connDB.put("url", dbObject.dbUrl);
          connDB.put("dbtable", prrequest);
          connDB.put("user", dbObject.dbUserName)
          connDB.put("password", dbObject.dbPassword)
          val filterParentJobDF = dbObject.sqlContext.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
          filterParentJobDF.cache()
          filename = filterParentJobDF.select("LOG_STORAGE_FILE_NAME").collectAsList().get(0).getString(0)
          endPoint = filterParentJobDF.select("ARGUMENT21").collectAsList().get(0).getString(0)
          outfilename = filterParentJobDF.select("OUT_STORAGE_FILE_NAME").collectAsList().get(0).getString(0)
          parentReqObject = new ParentReqObject(filename, outfilename, endPoint)
        }
      }
    } catch {
      case ex: Exception =>
        ex.printStackTrace();
        println("Exception while connecting to DB")
    }
    return parentReqObject
  }

  /**
   * Get logfilename from core concurrent requests
   */
  def getSourceInfo(dbObject: DBObject, sourceId: String, dateFormat: String): SourceObject = {
    println("Source ID:" + sourceId)
    var billRunFlag: String = "N"
    var sourceObject: SourceObject = null
    var connDB = new HashMap[String, String]
    connDB.put("driver", "oracle.jdbc.OracleDriver");
    connDB.put("url", dbObject.dbUrl);
    //connDB.put("dbtable", "adorb.INTG_SOURCES_CONFIG");
    connDB.put("user", dbObject.dbUserName)
    connDB.put("password", dbObject.dbPassword)

    val coreConqDF = dbObject.sqlContext.read.format("jdbc").option("dbtable", "adorb.INTG_SOURCES_CONFIG").options(connDB).load()

    if (coreConqDF != null) {
      println("Able to read INTG_SOURCES_CONFIG table")
      val filterParentJobDF = coreConqDF.filter("SOURCE_ID=" + sourceId).select("BILL_RUN_FLAG")
      billRunFlag = filterParentJobDF.first().getString(0)
      sourceObject = new SourceObject(billRunFlag, dateFormat)
    }
    return sourceObject
  }

  def getSFTPObject(dbObject: DBObject, endPoint: String): SFTPObject = {
    println("endPoint:" + endPoint)
    var sftpHost: String = null;
    var sftpUserName: String = null;
    var sftpPassword: String = null;
    var sftpPort: java.math.BigDecimal = null;
    var sftpFilePath: String = null;
    var logFileName: String = null;
    var sftpObject: SFTPObject = null

    val storageQuery = s"""(SELECT SFTP_HOST,SFTP_USER_NAME,SFTP_PASS_WORD,SFTP_PORT, SFTP_FILE_PATH FROM API_DETAILS_CONFIG WHERE API_ENDPOINT = '""" + endPoint + """' ) request """

    var connDB = new HashMap[String, String]
    connDB.put("driver", "oracle.jdbc.OracleDriver");
    connDB.put("url", dbObject.dbUrl);
    connDB.put("dbtable", storageQuery);
    connDB.put("user", dbObject.dbUserName)
    connDB.put("password", dbObject.dbPassword)
    val sftpDF = dbObject.sqlContext.read.format("jdbc").option("dbtable", storageQuery).options(connDB).load()
    sftpDF.cache()
    if (sftpDF != null) {
      println("Able to read API_DETAILS_CONFIG table")
      sftpHost = sftpDF.select("SFTP_HOST").collectAsList().get(0).getString(0)
      sftpUserName = sftpDF.select("SFTP_USER_NAME").collectAsList().get(0).getString(0)
      sftpPassword = sftpDF.select("SFTP_PASS_WORD").collectAsList().get(0).getString(0)
      sftpPort = sftpDF.select("SFTP_PORT").collectAsList().get(0).getDecimal(0)
      sftpFilePath = sftpDF.select("SFTP_FILE_PATH").collectAsList().get(0).getString(0)
      sftpObject = new SFTPObject(sftpHost, sftpUserName, sftpPassword, sftpPort, sftpFilePath)
    }
    println(sftpObject)
    return sftpObject
  }

  /**
   *
   */
  def updCoreConc(dbHost: String, dbUserName: String, dbPassword: String, successCount: Int, errorCount: Int, logFileName: String, jobConcReqId: Long): Unit = {
    try {
      val dbc: Connection = DriverManager.getConnection(dbHost, dbUserName, dbPassword)
      dbc.setAutoCommit(false);
      val st: PreparedStatement = dbc.prepareStatement(s"update adorb.CORE_CONCURRENT_REQUESTS " +
        s"set argument24 = $successCount, argument25 = $errorCount, SUCCESS_COUNT = $successCount, FAILURE_COUNT = $errorCount, " +
        s"ERROR_STORAGE_FILE_NAME = ? where REQUEST_ID = ? ")
      if (!errorCount.equals(0)) {
        st.setString(1, logFileName)
      } else {
        st.setString(1, null)
      }
      st.setString(2, (jobConcReqId).toString())
      st.execute()
      dbc.commit()
      dbc.close()
    } catch {
      case ex: Exception => {
        println("Exception" + ex.printStackTrace())
      }
    }
  }

  /**
   *
   */
  def validateDf(row: Row, colmn: String, dateFormat: String): Boolean = try {
    val format = if (dateFormat == "DD-MON-YYYY") {
      "dd-MMM-yyyy"
    } else if (dateFormat == "YYYY-MON-DD") {
      "yyyy-MMM-dd"
    } else if (dateFormat == "YY-MON-DD") {
      "yy-MMM-dd"
    } else if (dateFormat == "DD-MON-YY") {
      "dd-MMM-yy"
    } else {
      dateFormat
    }
    val DATE_TIME_FORMAT = format //"yyyy-MM-dd"
    var dt = row.getAs[String](colmn)
    if (dt != null && dt.trim() != "") {
      java.time.LocalDate.parse(dt, java.time.format.DateTimeFormatter.ofPattern(DATE_TIME_FORMAT)).atStartOfDay()
    }
    true
  } catch {
    case ex: java.time.format.DateTimeParseException => {
      // Handle exception if you want
      false
    }
  }

  /**
   *
   */
  def validateLongDf(row: Row, colmn: String): Boolean = try {
    var v = row.getAs[String](colmn);
    if (v != null && v != "") {
      var va = row.getAs[String](colmn).toDouble
    }
    true
  } catch {
    case ex: Exception => {
      false
    }
  }

  def calculateRFC2104HMAC(data: String, key: String): String = {
    var HMAC_SHA1_ALGORITHM = "HmacSHA1"
    var signingKey = new SecretKeySpec(key.getBytes(), HMAC_SHA1_ALGORITHM);
    var mac = Mac.getInstance(HMAC_SHA1_ALGORITHM)
    mac.init(signingKey)
    var rt = toHexString(mac.doFinal(data.getBytes()))
    return rt
  }

  def toHexString(buf: Array[Byte]): String = {
    var st = buf.map("%02x" format _).mkString
    return st
  }

  /**
   * Executes file system command and prints the result
   */
  def execCommnd(command: String): Unit = {
    println("Executing command:" + command)
    val process = Process(command).lines
    process.foreach(println)
  }

  //Context Enhancement
  def ContextImport(inputDF: DataFrame, spark: SparkSession, dbHost: String, conn: Properties, source: String, contextName: String,errMap:  Map[String, String]): DataFrame = {
    import spark.implicits._
    inputDF.createOrReplaceTempView("InputView")
    val conextLineqry = s"""(SELECT
                      CSL.DB_NAME,
                      CSL.CONTEXT_DETAIL_ID,
                      CSL.SOURCE_ENTITY,
                      CSL.source_type,
                      CSL.SOURCE_LOOKUP_TYPE,
                      CSL.SOURCE_LOOKUP_CODE
                      FROM CONTEXT_SENSITIVE_LINES CSL, CONTEXT_SENSITIVE_HDR CSH
                      WHERE CSL.CONTEXT_HDR_ID = CSH.CONTEXT_HDR_ID AND CONTEXT_NAME = '$contextName' )""" stripMargin

    println("conextLineqry" + conextLineqry)
    val contextMapDF = spark.read.jdbc(dbHost, conextLineqry, conn)
    contextMapDF.cache()
    contextMapDF.createOrReplaceTempView("CONTEXT_SENSITIVE_LINES_tbl")

    var resDF = inputDF
    if (!resDF.isEmpty) {
      val contextMap = contextMapDF.rdd.map(req => req(0).toString -> List(req(1).toString, req(2).toString, req(3).toString, req(4).toString, req(5).toString))
        .collect().toMap
      println("testList:" + contextMap)

      val clvQry = s"""(select LOOKUP_TYPE, LOOKUP_CODE, MEANING from CORE_LOOKUP_VALUES)"""
      val clvDF = spark.read.jdbc(dbHost, clvQry, conn)
      clvDF.createOrReplaceTempView("ContextJoinView")
      contextMap.keys.foreach { k =>
        println("l :" + k + "contextMap(0) :" + contextMap(k)(0) + "contextMap(2) :" + contextMap(k)(2))

        val dynQry =
          s"""(SELECT i.*, ii.${contextMap(k)(4)} AS ${k}_code
                    FROM InputView i
                    LEFT JOIN ContextJoinView ii
                    ON LOOKUP_TYPE = '${contextMap(k)(3)}' AND meaning = i.${k})"""
        println("Query" + dynQry)
        resDF = spark.sql(dynQry).cache()
        spark.sql("drop view InputView")
        resDF = resDF.withColumn("Error_Message",
          when(col(s"${k}").isNotNull && col(s"${k}_code").isNull,
              concat_ws(",", $"Error_Message", concat(lit(errMap.getOrElse("DI-CNX-SEN-1001", null))/*lit("Given meaning is not valid")*/, lit(""))))
            .otherwise($"Error_Message"))
          .withColumn("Error_Message", when(col(s"${k}").isNull && col(s"${k}_code").isNull,
            concat_ws(",", $"Error_Message", concat(lit(errMap.getOrElse("DI-CNX-SEN-1002", null))/*lit("Meaning is not given")*/, lit(""))))
            .otherwise($"Error_Message"))
          .withColumn(s"${k}",
            when(col("Error_Message").isNull, col(s"${k}_code")).otherwise(col(s"${k}"))).drop(s"${k}_code")
        resDF.createOrReplaceTempView("InputView")
        resDF.cache()
      }
    }
    resDF
  }
}