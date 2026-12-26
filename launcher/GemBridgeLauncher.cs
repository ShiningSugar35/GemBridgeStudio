using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Windows.Forms;

namespace GemBridgeLauncher
{
    internal static class Program
    {
        private static string QuoteArg(string arg)
        {
            if (string.IsNullOrEmpty(arg)) return "\"\"";
            if (arg.IndexOfAny(new[] { ' ', '\t', '"' }) < 0) return arg;
            return "\"" + arg.Replace("\"", "\\\"") + "\"";
        }

        [STAThread]
        private static int Main(string[] args)
        {
            string baseDir = AppDomain.CurrentDomain.BaseDirectory;
            string venvPythonW = Path.Combine(baseDir, ".venv", "Scripts", "pythonw.exe");
            string venvPython = Path.Combine(baseDir, ".venv", "Scripts", "python.exe");
            string exe = File.Exists(venvPythonW) ? venvPythonW : (File.Exists(venvPython) ? venvPython : "pythonw.exe");

            var sb = new StringBuilder("-m gembridge.desktop");
            foreach (string a in args)
            {
                sb.Append(' ').Append(QuoteArg(a));
            }

            var psi = new ProcessStartInfo
            {
                FileName = exe,
                Arguments = sb.ToString(),
                WorkingDirectory = baseDir,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            psi.EnvironmentVariables["PYTHONUTF8"] = "1";

            try
            {
                Process.Start(psi);
                return 0;
            }
            catch (Exception ex)
            {
                MessageBox.Show(
                    "无法启动 GemBridge Studio：\n" + ex.Message + "\n\n请确认目录中包含 .venv 环境或系统已安装 Python。",
                    "GemBridge Studio",
                    MessageBoxButtons.OK,
                    MessageBoxIcon.Error
                );
                return 1;
            }
        }
    }
}
