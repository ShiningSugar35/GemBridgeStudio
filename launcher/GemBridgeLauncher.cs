using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;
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

            var candidates = new List<string>();
            foreach (string c in new[] { venvPythonW, venvPython, "pythonw.exe", "python.exe" })
            {
                if (candidates.Contains(c)) continue;
                // Named interpreters without a directory are resolved from PATH by Process.Start.
                if (Path.IsPathRooted(c) && !File.Exists(c)) continue;
                candidates.Add(c);
            }

            string arguments = "-m gembridge.desktop";
            var sb = new StringBuilder(arguments);
            foreach (string a in args)
            {
                sb.Append(' ').Append(QuoteArg(a));
            }
            arguments = sb.ToString();

            var errors = new StringBuilder();
            foreach (string exe in candidates)
            {
                try
                {
                    var psi = new ProcessStartInfo
                    {
                        FileName = exe,
                        Arguments = arguments,
                        WorkingDirectory = baseDir,
                        UseShellExecute = false,
                        CreateNoWindow = true,
                    };
                    psi.EnvironmentVariables["PYTHONUTF8"] = "1";
                    Process proc = Process.Start(psi);
                    if (proc == null)
                    {
                        errors.AppendLine(exe + ": Process.Start returned null");
                        continue;
                    }

                    // A broken .venv (stale home path / missing python312 runtime) exits
                    // immediately with a non-zero code; detect that and try the next Python.
                    for (int i = 0; i < 25; i++)
                    {
                        if (proc.HasExited) break;
                        Thread.Sleep(200);
                    }
                    if (!proc.HasExited)
                    {
                        return 0;
                    }
                    int exitCode = proc.ExitCode;
                    if (exitCode == 0)
                    {
                        return 0;
                    }
                    errors.AppendLine(exe + " exited immediately with code " + exitCode);
                }
                catch (Exception ex)
                {
                    errors.AppendLine(exe + ": " + ex.Message);
                }
            }

            MessageBox.Show(
                "无法启动 GemBridge Studio：\n" + errors.ToString()
                + "\n请确认目录中包含可用的 Python 3.12 环境（.venv），或先安装 Python 3.12。",
                "GemBridge Studio",
                MessageBoxButtons.OK,
                MessageBoxIcon.Error
            );
            return 1;
        }
    }
}
