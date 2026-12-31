name := "stream-gateway"
maintainer := "Stream Gateway maintainers"
version := "0.1.0"
scalaVersion := "3.4.2"
enablePlugins(PekkoGrpcPlugin, JavaAppPackaging)
Compile / mainClass := Some("gateway.Main")
Test / parallelExecution := false
libraryDependencies ++= Seq(
  "org.apache.pekko" %% "pekko-actor-typed" % "1.1.2",
  "org.apache.pekko" %% "pekko-stream" % "1.1.2",
  "org.apache.pekko" %% "pekko-http" % "1.1.0",
  "org.apache.pekko" %% "pekko-slf4j" % "1.1.2",
  "org.apache.kafka" % "kafka-clients" % "3.9.1",
  "ch.qos.logback" % "logback-classic" % "1.5.18",
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)

// Isolated development broker. Never included in the gateway distribution.
lazy val broker = project.in(file("integration/broker")).settings(
  scalaVersion := "2.13.16",
  libraryDependencies += "org.apache.kafka" %% "kafka" % "3.9.1",
  publish / skip := true
)
