// Package sequencefile implements pure-Go encoding, decoding, streaming,
// random-access reading, and verification for uncompressed Apache Hadoop
// SequenceFile v6 containers using org.apache.hadoop.io.Text keys and values.
//
// It has zero third-party dependencies and operates on standard io.Reader,
// io.Writer, and io.ReadSeeker interfaces, so it can be used with local files,
// in-memory buffers, or external storage clients such as HDFS.
//
// Binary compatibility has been verified against Apache Hadoop 3.3.1
// SequenceFile.Reader and SequenceFile.Writer (CompressionType.NONE,
// Text/Text, appendIfExists).
package sequencefile
