"""Compiler le code GraphX sans démarrer une application Spark."""
import os
import subprocess
import tempfile
from pathlib import Path

source=Path('/workspace/scripts/graphx.scala').read_text(encoding='utf-8')
with tempfile.TemporaryDirectory(prefix='urgence-scalac-') as folder:
    path=Path(folder)/'CompileGraphX.scala'
    path.write_text('object CompileGraphX {\nval spark: org.apache.spark.sql.SparkSession = null\nval sc: org.apache.spark.SparkContext = null\n'+source+'\n}',encoding='utf-8')
    result=subprocess.run(['java','-Xmx512m','-cp',os.environ['SPARK_HOME']+'/jars/*',
                           'scala.tools.nsc.Main','-usejavacp','-d',folder,str(path)])
    if result.returncode:
        raise SystemExit(result.returncode)
print('Compilation Scala GraphX OK')
