using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib
{
    public class LogSystem
    {

        public static LogSystem instance = new LogSystem();

        public static void WriteLine(String data)
        {
            instance.Internal_WriteLine(data);
        }
        
        public static void WriteError(String data)
        {
            instance.Internal_WriteError(data);
        }

        public static void WriteErrorLine(String data)
        {
            instance.Internal_WriteErrorLine(data);
        }

        public static void WriteException(Exception e)
        {
            instance.Internal_WriteException(e);
        }

        protected virtual void Internal_WriteLine(string data) { }
        protected virtual void Internal_WriteError(string data) { }
        protected virtual void Internal_WriteErrorLine(string data) { }
        protected virtual void Internal_WriteException(Exception e) { }
    }
}
