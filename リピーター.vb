Private Function 名前抽出(customername As String) As String

    Dim i, MAX_row As Integer
    
    '名字リストからデータ取り込み
    ThisWorkbook.Worksheets("名字リスト").Activate
    
    'Columns(1).Insert Shift:=xlDown
    MAX_row = ActiveSheet.Range("A65536").End(xlUp).Row
    
    名前抽出 = ""

    For i = 1 To MAX_row
    
    'Debug.Print Cells(i, 1).Value
        If InStr(customername, Cells(i, 1).Value) <> 0 Then
        
            名前抽出 = Mid(customername, Len(Cells(i, 1).Value) + 1)
            Exit For
        End If
    Next
    

End Function


Private Function ブラックリスト(customername As String) As Boolean

    Dim i, MAX_row As Integer
    
    'ブラックリストからデータ取り込み
    ThisWorkbook.Worksheets("BL").Activate
    
    'Columns(1).Insert Shift:=xlDown
    MAX_row = ActiveSheet.Range("A65536").End(xlUp).Row
    
    ブラックリスト = False

    For i = 1 To MAX_row
    
    'Debug.Print Cells(i, 1).Value
        If customername = Cells(i, 1).Value Then
        
            ブラックリスト = True
            Exit For
        End If
    Next

End Function

Public Function GenderEstimate2(strMK As String) As Integer


    GenderEstimate2 = 0
    strMK = Replace(Replace(Replace(strMK, "　", ""), " ", ""), "「", "")
    
    'デバッグ用。こいつをブレークポイントに持ってきて挙動を確認する
    'If strMK Like "理世" Then
    '    Debug.Print strMK
    'End If
    
    Select Case True
    
    '----------------------------------------------
    'Level1:100％男性 or 女性と言って差し支えないようなマッチ
    '----------------------------------------------
    
    '男性：名前：末尾の漢字をマッチ
        Case strMK Like "*夫" Or strMK Like "*雄" Or strMK Like "*男" Or strMK Like "*朗" Or strMK Like "*郎" Or strMK Like "*比古" Or strMK Like "*彦" Or strMK Like "*麻呂" Or _
        strMK Like "*麿" Or strMK Like "*満" Or strMK Like "*洋" Or strMK Like "*章" Or strMK Like "*顕" Or strMK Like "*嗣" Or strMK Like "*志" Or strMK Like "*八" Or _
        strMK Like "*鷹" Or strMK Like "*一" Or strMK Like "*助" Or strMK Like "*輔" Or strMK Like "*丞" Or strMK Like "*鉄" Or strMK Like "*哲" Or strMK Like "*道" Or _
        strMK Like "*通" Or strMK Like "*作" Or strMK Like "*兼" Or strMK Like "*鉄" Or strMK Like "*亮" Or strMK Like "*晃" Or strMK Like "*昭" Or strMK Like "*顕" Or _
        strMK Like "*士" Or strMK Like "*行" Or strMK Like "*則" Or strMK Like "*征" Or strMK Like "*浩" Or strMK Like "*宏" Or strMK Like "*博" Or strMK Like "*之" Or _
        strMK Like "*徳" Or strMK Like "*平" Or strMK Like "*兵" Or strMK Like "*介" Or strMK Like "*三" Or strMK Like "*五" Or strMK Like "*吾" Or strMK Like "*弘" Or _
        strMK Like "*寛" Or strMK Like "*憲" Or strMK Like "*煕" Or strMK Like "*伍" Or strMK Like "*迫" Or strMK Like "*暢" Or strMK Like "*隆" Or strMK Like "*崇" Or _
        strMK Like "*宗" Or strMK Like "*悟" Or strMK Like "*典" Or strMK Like "*馬" Or strMK Like "*武" Or strMK Like "*地" Or strMK Like "*人" Or strMK Like "*邦" Or _
        strMK Like "*匡" Or strMK Like "*斗" Or strMK Like "*翔" Or strMK Like "*勝" Or strMK Like "*将" Or strMK Like "*仁" Or strMK Like "*気" Or strMK Like "*機" Or _
        strMK Like "*謙" Or strMK Like "*久" Or strMK Like "*信" Or strMK Like "*延" Or strMK Like "*伸" Or strMK Like "*宣" Or strMK Like "*二" Or strMK Like "*広" Or _
        strMK Like "*巳" Or strMK Like "*吉" Or strMK Like "*収" Or strMK Like "*修" Or strMK Like "*児" Or strMK Like "*秀" Or strMK Like "*基" Or strMK Like "?雅" Or _
        strMK Like "*至" Or strMK Like "*慶" Or strMK Like "*啓" Or strMK Like "*磨" Or strMK Like "*次" Or strMK Like "*康" Or strMK Like "*臣" Or strMK Like "*拓" Or _
        strMK Like "*輝" Or strMK Like "*彰" Or strMK Like "*俊" Or strMK Like "*峻" Or strMK Like "*駿" Or strMK Like "*祥" Or strMK Like "*視" Or strMK Like "*達" Or _
        strMK Like "*富" Or strMK Like "*高" Or strMK Like "*統" Or strMK Like "*騎" Or strMK Like "*城" Or strMK Like "*斉" Or strMK Like "*靖" Or strMK Like "*雍" Or _
        strMK Like "*泰" Or strMK Like "*真" Or strMK Like "*剛" Or strMK Like "*誉" Or strMK Like "*義" Or strMK Like "*範" Or strMK Like "*守" Or strMK Like "*拡" Or _
        strMK Like "*治" Or strMK Like "*敏" Or strMK Like "*久" Or strMK Like "*登" Or strMK Like "*賀" Or strMK Like "*忠" Or strMK Like "*就" Or strMK Like "?卓" Or _
        strMK Like "*斎" Or strMK Like "*多" Or strMK Like "*汰" Or strMK Like "*毅" Or strMK Like "*聞" Or strMK Like "*蔵" Or strMK Like "*充" Or strMK Like "*盈" Or _
        strMK Like "*允" Or strMK Like "*規" Or strMK Like "*正" Or strMK Like "*揮" Or strMK Like "*儀" Or strMK Like "*孝" Or strMK Like "*峰" Or strMK Like "?親" Or _
        strMK Like "?稔" Or strMK Like "*愉" Or strMK Like "?郷" Or strMK Like "*駄" Or strMK Like "*詞" Or strMK Like "*昌" Or strMK Like "*政" Or strMK Like "?旭" Or _
        strMK Like "?暉" Or strMK Like "?尊" Or strMK Like "?氏" Or strMK Like "?堂" Or strMK Like "?陛" Or strMK Like "?誠" Or strMK Like "?厚" Or strMK Like "?豪" Or _
        strMK Like "?進" Or strMK Like "*宝" Or strMK Like "?朝" Or strMK Like "?航" Or strMK Like "?國" Or strMK Like "?国" Or strMK Like "?頼" Or strMK Like "?経" Or _
        strMK Like "?氣" Or strMK Like "?也" Or strMK Like "*史" Or strMK Like "*裕" Or _
        (strMK Like "*紘" And Not strMK Like "千紘")
            GenderEstimate2 = 1: GoTo SKIPPOINT
    
    '男性：名前：どの位置にあってもマッチ
        Case strMK Like "*大*" Or strMK Like "*滋*" Or strMK Like "?茂?" Or strMK Like "*陸*" Or strMK Like "*健*" Or strMK Like "*太*" Or strMK Like "*龍*" Or strMK Like "*竜*" Or _
        strMK Like "*孟*" Or strMK Like "*王*" Or strMK Like "*力*"
            GenderEstimate2 = 1: GoTo SKIPPOINT
            
    '男性：名前：頭にこの文字があるとマッチ
        Case strMK Like "一?" Or strMK Like "脩*" Or strMK Like "勇*" Or strMK Like "皓*" Or strMK Like "岳*" Or strMK Like "玄?" Or strMK Like "建?" Or strMK Like "雄?" Or _
        (strMK Like "茂?" And Not strMK Like "?[子美]")
            GenderEstimate2 = 1: GoTo SKIPPOINT
        
    '男性：1文字・2文字・固定ネーム
        Case strMK Like "誠" Or strMK Like "徹" Or strMK Like "悟" Or strMK Like "覚" Or strMK Like "航" Or strMK Like "亘" Or strMK Like "渉" Or strMK Like "篤" Or _
        strMK Like "中" Or strMK Like "隆" Or strMK Like "崇" Or strMK Like "豊" Or strMK Like "豪" Or strMK Like "剛" Or strMK Like "敦" Or strMK Like "懿" Or _
        strMK Like "勝" Or strMK Like "翔" Or strMK Like "将" Or strMK Like "強" Or strMK Like "仁" Or strMK Like "慎" Or strMK Like "匠" Or strMK Like "巧" Or _
        strMK Like "卓" Or strMK Like "拓" Or strMK Like "涼" Or strMK Like "聡" Or strMK Like "慧" Or strMK Like "健" Or strMK Like "新" Or strMK Like "充" Or _
        strMK Like "晟" Or strMK Like "栄" Or strMK Like "凱" Or strMK Like "厚" Or strMK Like "弦" Or strMK Like "甫" Or strMK Like "創" Or strMK Like "隼" Or _
        strMK Like "司" Or strMK Like "学" Or strMK Like "曜" Or strMK Like "耀" Or strMK Like "直" Or strMK Like "理" Or strMK Like "立" Or strMK Like "吏" Or _
        strMK Like "護" Or strMK Like "衛" Or strMK Like "敬" Or strMK Like "格" Or strMK Like "築" Or strMK Like "麟" Or strMK Like "楽" Or strMK Like "錬" Or _
        strMK Like "類" Or strMK Like "塁" Or strMK Like "奨" Or strMK Like "茂" Or strMK Like "稔" Or strMK Like "功" Or strMK Like "貢" Or _
        strMK Like "朋央" Or strMK Like "達望" Or strMK Like "信貴" Or strMK Like "康貴" Or strMK Like "瑠偉" Or strMK Like "博文" Or strMK Like "敏生" Or _
        strMK Like "裕[幸己喜将將]" Or strMK Like "貴[幸己喜将將]"
            GenderEstimate2 = 1: GoTo SKIPPOINT
        
    '女性：名前：末尾をマッチ
        Case strMK Like "*子" Or strMK Like "*奈" Or strMK Like "*那" Or strMK Like "*菜" Or strMK Like "*衣" Or strMK Like "*依" Or strMK Like "*弓" Or _
        strMK Like "*桐" Or strMK Like "*華" Or strMK Like "*加" Or strMK Like "*恵" Or strMK Like "*歌" Or strMK Like "*絵" Or strMK Like "*恵" Or _
        strMK Like "*織" Or strMK Like "*乃" Or strMK Like "*音" Or strMK Like "*苗" Or strMK Like "*莉" Or strMK Like "*捺" Or strMK Like "*亜" Or _
        strMK Like "*梨" Or strMK Like "*枝" Or strMK Like "*姫" Or strMK Like "?麗" Or strMK Like "*江" Or strMK Like "*香" Or strMK Like "*彩"
            GenderEstimate2 = 2: GoTo SKIPPOINT
        
    '女性：名前：どの位置にあってもマッチ
        Case strMK Like "*花*" Or strMK Like "*愛*" Or strMK Like "*妃*" Or strMK Like "*紗*" Or strMK Like "*沙*" Or strMK Like "*桜*" Or _
        strMK Like "*百合*" Or strMK Like "*杏*" Or strMK Like "*萌*"
            GenderEstimate2 = 2: GoTo SKIPPOINT
    
    '女性：頭にこの文字があるとマッチ
        Case strMK Like "亜希*" Or strMK Like "亜紀*" Or strMK Like "桃*" Or strMK Like "菫*" Or strMK Like "茉*" Or strMK Like "絢*" Or strMK Like "菜*" Or strMK Like "奈*" Or _
        strMK Like "木綿*" Or strMK Like "芽*" Or strMK Like "笑*"
            GenderEstimate2 = 2: GoTo SKIPPOINT
            
    '女性：1文字・固定ネーム
        Case strMK Like "美佳" Or strMK Like "美嘉" Or strMK Like "舞" Or strMK Like "凛" Or strMK Like "朱" Or strMK Like "茜" Or strMK Like "彩" Or strMK Like "栞" Or _
        strMK Like "美紀" Or strMK Like "あおい" Or strMK Like "紫" Or strMK Like "弥生" Or strMK Like "環" Or strMK Like "伊世" Or strMK Like "咲" Or strMK Like "晶" Or strMK Like "梢"
            GenderEstimate2 = 2: GoTo SKIPPOINT
        
    '----------------------------------------------
    'Level2：漢字の読みや文字長によって男女判定が変わる可能性のあるもの
    '上記でマッチングできなかったものがここに到達します。
    '----------------------------------------------
        
             
    
    '樹　の判定、ちょっと複雑です
        Case strMK Like "*樹"
    
            If strMK Like "美*" Then GenderEstimate2 = 2: GoTo SKIPPOINT    '「美」が名前の先頭である場合は女性
    
    '利　の判定「あぐり」でもこの字の場合のみ男性です。
        Case strMK Like "*利"
                If strMK Like "亜久利" Then GenderEstimate2 = 1: GoTo SKIPPOINT
                If strMK Like "勝利" Then GenderEstimate2 = 1: GoTo SKIPPOINT
                GenderEstimate2 = 1
    
        
    '咲　の判定、「実咲」「美咲」の場合のみ女性
        Case strMK Like "*咲"
                If strMK Like "[実美]咲" Then GenderEstimate2 = 2: GoTo SKIPPOINT
    
        
    '香　の判定。2文字名で香からはじまるときだけ女性。
    'しずか などは亀井静香の例もあるので別の漢字へのマッチングに引っ掛ける。
        Case strMK Like "香?"
            GenderEstimate2 = 2: GoTo SKIPPOINT
        Case strMK Like "?香?"
            GenderEstimate2 = 2: GoTo SKIPPOINT
    
    
    '飛　の判定、「飛鳥」の場合は言及を避ける。それ以外は男性
        Case strMK Like "*飛*"
            If strMK Like "飛鳥" Then GoTo SKIPPOINT
            GenderEstimate2 = 1
    

            
    '希　の判定は逃げます。何かいい案あればどうぞ
    
                   
    '慧　の判定
        Case strMK Like "?慧"
            If strMK Like "詩慧" Then GenderEstimate2 = 2: GoTo SKIPPOINT
            GenderEstimate2 = 1: GoTo SKIPPOINT
                    
        End Select
SKIPPOINT:

End Function


Private Function whc(shohinnum As String) As Boolean

    whc = False
    If Left(shohinnum, 3) = "301" Or Left(shohinnum, 3) = "309" Then
    
        whc = True
    Else
        
        whc = False
    End If
End Function



Private Sub testmain()

Dim お名前姓 As String
Dim お名前名 As String
Dim 性別ID As Integer

お名前姓 = "山田"
お名前名 = "美嘉"

            'If IsEmpty(性別ID) = True Then
            
                If IsEmpty(お名前名) = True Or お名前名 = "" Or _
                    InStr(お名前名, "　") <> 0 Or InStr(お名前名, " ") <> 0 Then
            
            
                        性別ID = GenderEstimate2(名前抽出(お名前姓))
                        Debug.Print 名前抽出(お名前姓)
                Else
                
                        性別ID = GenderEstimate2(お名前名)
                        
                        Debug.Print "b"
                End If
                    
            'End If
        Debug.Print 性別ID
       
End Sub



Sub 自社オーダー並び替え楽天リピーターあり()

    Application.ScreenUpdating = False
    
    Dim today As Date
    Dim MAX_row, i, j, k, kosu, plusi, chosei, souryou1, dokon(), doi, doj As Integer
    Dim souryou, defflg As Boolean
    Dim filename, closefilename, closefilename2 As String
    Dim OrderItem As Worksheet
    Dim kari As String
    
    defflg = False
    
    filename = Replace(ActiveWorkbook.Name, ".csv", "")
    
    Set OrderItem = Worksheets(1)
    
    today = Date
    'Columns(1).Insert Shift:=xlDown
    MAX_row = ActiveSheet.Range("A65536").End(xlUp).Row
    closefilename = ActiveWorkbook.Name
    
    
    ReDim dokon(MAX_row)
    doi = 0
    doflg = False
    kosu = Cells(1, Cells.Find("数量", LookAt:=xlWhole).Column).Value
            Range(Cells(2, 1), Cells(ActiveSheet.Cells(rows.Count, 1).End(xlUp).Row, Range("A1").End(xlToRight).Column)) _
            .Sort Key1:=Worksheets(1).Cells(1, 4), order1:=xlAscending
            Range(Cells(2, 1), Cells(ActiveSheet.Cells(rows.Count, 1).End(xlUp).Row, Range("A1").End(xlToRight).Column)) _
            .Sort Key1:=Worksheets(1).Cells(1, 3), order1:=xlAscending


    For i = 2 To MAX_row
        kosu = Cells(i, Cells.Find("数量", LookAt:=xlWhole).Column).Value
        If kosu > 1 Then
            MAX_row = MAX_row + (kosu - 1)
        End If
        If Cells(i, Cells.Find("送料", LookAt:=xlWhole).Column).Value > 0 And OrderItem.Cells(i, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value <> OrderItem.Cells(i + 1, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value Then
            MAX_row = MAX_row + 1
        End If
        
        '同梱確認
        If Cells(i, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value <> Cells(i + 1, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value Then
        
        
            If Cells(i, Cells.Find("送付先お名前1", LookAt:=xlWhole).Column).Value & Cells(i, Cells.Find("送付先お名前2", LookAt:=xlWhole).Column).Value = _
                 Cells(i + 1, Cells.Find("送付先お名前1", LookAt:=xlWhole).Column).Value & Cells(i + 1, Cells.Find("送付先お名前2", LookAt:=xlWhole).Column).Value And _
                Cells(i, Cells.Find("送付先住所1", LookAt:=xlWhole).Column).Value & Cells(i, Cells.Find("送付先住所2", LookAt:=xlWhole).Column).Value = _
                 Cells(i + 1, Cells.Find("送付先住所1", LookAt:=xlWhole).Column).Value & Cells(i + 1, Cells.Find("送付先住所2", LookAt:=xlWhole).Column).Value Then

                If doi > 0 Then
                    If dokon(doi - 1) <> Cells(i, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value Then
                        dokon(doi) = Cells(i, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value
                        doi = doi + 1
                    End If
                    
                ElseIf doi = 0 Then
                    dokon(doi) = Cells(i, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value
                    doi = doi + 1
                End If
                dokon(doi) = Cells(i + 1, Cells.Find("注文番号", LookAt:=xlWhole).Column).Value
                doi = doi + 1
                
            End If
        End If
            
    Next
    
    
        Range(Cells(2, 1), Cells(ActiveSheet.Cells(rows.Count, 1).End(xlUp).Row, Range("A1").End(xlToRight).Column)) _
            .Sort Key1:=Worksheets(1).Cells(1, 1), order1:=xlAscending
    
    
    Workbooks.Add
    chosei = 0
        Dim FoundCell As Range
        Dim リピーター As Boolean
        Dim firstAddress As String
        Dim filename3, filename2, hanteitel, hanteiyubin, hanteimail, hanteibrith, haiteiadress, username As String
        Dim chumon As Integer
        filename3 = ActiveWorkbook.Name

        If 外部データ取り込みfilename(desktop_PATH & "\frameリピーター.csv") = False Then
            
            If 外部データ取り込み = False Then Exit Sub
        End If
        closefilename2 = ActiveWorkbook.Name
        filename2 = ActiveWorkbook.Name
        
        Workbooks(filename3).Activate
        Worksheets(1).Activate
    
    For i = 2 To MAX_row

        kosu = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("数量", LookAt:=xlWhole).Column).Value
        souryou = False
        If OrderItem.Cells(i - chosei, OrderItem.Cells.Find("送料", LookAt:=xlWhole).Column).Value > 0 Then
            souryou = True
        End If
        
        Cells(i, 1).Value = Day(today)                                      '今日の日付
        Cells(i, 2).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value

        Cells(i, 3).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("メールアドレス", LookAt:=xlWhole).Column).Value                           'メールアドレス
        Cells(i, 4).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(姓)", LookAt:=xlWhole).Column).Value & OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value          '氏名
        '送付先氏名が違う時は色を変える
        If Cells(i, 4).Value <> OrderItem.Cells(i - chosei, OrderItem.Cells.Find("送付先お名前1", LookAt:=xlWhole).Column).Value & OrderItem.Cells(i - chosei, OrderItem.Cells.Find("送付先お名前2", LookAt:=xlWhole).Column).Value Then
            Cells(i, 4).Font.ColorIndex = 3
        End If
        '送付先
        If IsEmpty(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("生年月日", LookAt:=xlWhole).Column).Value) = False Then
            Cells(i, 5).Value = DateDiff("yyyy", OrderItem.Cells(i - chosei, OrderItem.Cells.Find("生年月日", LookAt:=xlWhole).Column).Value, today)    '年齢
        Else
            Cells(i, 5).Value = ""
        End If
        
      
        If IsEmpty(Cells(i, 6).Value) = True Then
             Cells(i, 6).Interior.ColorIndex = 6
        End If
        
        Cells(i, 7).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("要望等", LookAt:=xlWhole).Column).Value                             '要望等
        Cells(i, 8).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お届け時間帯", LookAt:=xlWhole).Column).Value                            'お届け時刻
        Cells(i, 9).NumberFormat = "000000000000"
        Cells(i, 9).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("商品コード", LookAt:=xlWhole).Column).Value                          '商品コード        
        Cells(i, 10).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("商品名", LookAt:=xlWhole).Column).Value      '商品名
        Cells(i, 11).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("色", LookAt:=xlWhole).Column).Value      '色
        Cells(i, 15).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("支払い方法(名称)", LookAt:=xlWhole).Column).Value                   '支払い方法
        Cells(i, 12).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("サイズ", LookAt:=xlWhole).Column).Value                     'サイズ
        Cells(i, 13).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("単価", LookAt:=xlWhole).Column).Value                       '単価
        Cells(i, 17).NumberFormat = "m/d"
        Cells(i, 17).HorizontalAlignment = xlLeft
        Cells(i, 17).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お届け予定日", LookAt:=xlWhole).Column).Value           'お届け日
        Cells(i, 14).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("都道府県", LookAt:=xlWhole).Column).Value               '都道府県
        Cells(i, 18).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("配送伝票番号", LookAt:=xlWhole).Column).Value           '伝票番号
        If OrderItem.Cells(i - chosei, OrderItem.Cells.Find("値引き", LookAt:=xlWhole).Column).Value <> 0 Then
            Cells(i, 19).Value = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("値引き", LookAt:=xlWhole).Column).Value                 '値引き
        End If
            
            

            'amazonpay用
            If IsEmpty(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("性別(ID)", LookAt:=xlWhole).Column).Value) = True Then
            
                If IsEmpty(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value) = True Or OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value = "" Or _
                    InStr(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value, "　") <> 0 Or InStr(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value, " ") <> 0 Then
            
                        OrderItem.Cells(i - chosei, OrderItem.Cells.Find("性別(ID)", LookAt:=xlWhole).Column).Value = GenderEstimate2(名前抽出(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(姓)", LookAt:=xlWhole).Column).Value))
                Else
                
                        OrderItem.Cells(i - chosei, OrderItem.Cells.Find("性別(ID)", LookAt:=xlWhole).Column).Value = GenderEstimate2(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(名)", LookAt:=xlWhole).Column).Value)
                        
                        Debug.Print 名前抽出(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("お名前(姓)", LookAt:=xlWhole).Column).Value)
                End If
                
                Workbooks(filename3).Activate
            End If
       
       
            If defflg = False Then
                
                'リピーター
                hanteitel = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("電話番号3", LookAt:=xlWhole).Column).Value
                hanteiyubin = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("郵便番号1", LookAt:=xlWhole).Column).Value
                If Len(hanteiyubin) <= 1 Then
                    hanteiyubin = "0" & hanteiyubin
                End If
                hanteimail = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("メールアドレス", LookAt:=xlWhole).Column).Value
                hanteibrith = OrderItem.Cells(i - chosei, OrderItem.Cells.Find("生年月日", LookAt:=xlWhole).Column).Value
                username = Cells(i, 4).Value
                
                リピーター = False
                Workbooks(filename2).Activate
                With Range("C:C")
                    Set FoundCell = .Find(username, LookIn:=xlValues, LookAt:=xlPart)
                If FoundCell Is Nothing Then
                    リピーター = False
                Else
                    firstAddress = FoundCell.Address
                    Do
        
                        If InStr(Cells(FoundCell.Row, 1).Value, hanteitel) <> 0 Or _
                            InStr(Cells(FoundCell.Row, 2).Value, Left(hanteiyubin, 3)) <> 0 Or _
                             InStr(Cells(FoundCell.Row, 4).Value, hanteimail) <> 0 Or _
                              InStr(Cells(FoundCell.Row, 5).Value, hanteibrith) <> 0 Then
                               
                               リピーター = True
                        Else
                            リピーター = False
                        End If
                                    
                        Set FoundCell = .FindNext(FoundCell)
                        If FoundCell Is Nothing Or リピーター = True Then Exit Do
                        
                    Loop Until FoundCell.Address = firstAddress
                    
                End If
                End With
                
                Workbooks(filename3).Activate
                If リピーター = True Then
                    Cells(i, 6).Value = repeater(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("性別(ID)", LookAt:=xlWhole).Column).Value)
                Else
                    Cells(i, 6).Value = sinki(OrderItem.Cells(i - chosei, OrderItem.Cells.Find("性別(ID)", LookAt:=xlWhole).Column).Value)
                End If
                
                If IsEmpty(Cells(i, 6).Value) = True Then
                 Cells(i, 6).Interior.ColorIndex = 6
                End If
            Else
                Cells(i, 6).Value = Cells(i - 1, 6).Value
            End If

    If OrderItem.Cells(i - chosei, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value = OrderItem.Cells(i - chosei + 1, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value Then
        defflg = True
    Else
        defflg = False
    End If  
               
        '個数の処理
        If kosu > 1 Then
            For j = 2 To kosu
                rows(i).Copy
                rows(i).EntireRow.Insert
                i = i + 1
                chosei = chosei + 1
                'MAX_row = MAX_row + 1
            Next
        End If
        
        '送料の処理
        If souryou = True And OrderItem.Cells(i - chosei, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value <> OrderItem.Cells(i - chosei + 1, OrderItem.Cells.Find("注文番号", LookAt:=xlWhole).Column).Value Then
            rows(i).Copy
            i = i + 1
            'MAX_row = MAX_row + 1
            rows(i).EntireRow.Insert
            Cells(i, 9).Value = ""
            Cells(i, 10).Value = "送料"
            Cells(i, 11).Value = ""
            Cells(i, 12).Value = ""
            Cells(i, 13).Value = OrderItem.Cells(i - chosei - 1, OrderItem.Cells.Find("送料", LookAt:=xlWhole).Column).Value
            chosei = chosei + 1
        End If
    Next


    '同梱ある場合
    If 0 < UBound(dokon, 1) Then
           
        For i = 0 To doi
        
            Cells(Cells.Find(dokon(i), LookAt:=xlWhole).Row, 4).Interior.ColorIndex = 39
        Next
        
    End If
    
    MAX_row = ActiveSheet.Range("A65536").End(xlUp).Row
    
    Cells.Select
    With Selection
        .VerticalAlignment = xlVAlignBottom     '[縦位置]
        .WrapText = False                       '[折り返して全体を表示する]
        .Font.Size = 9
        .EntireColumn.AutoFit                   '列幅自動調節
        .RowHeight = 22.5
    End With
    Cells(1, 1).Select


    'ブラックリスト
    filename3 = ActiveWorkbook.Name
    For i = 2 To MAX_row

        Workbooks(filename3).Activate
        
        If Cells(i - 1, 2).Value <> Cells(i, 2).Value Then
            If ブラックリスト(Cells(i, 4).Value) = True Then
            
                Workbooks(filename3).Activate
                Range(Cells(i, 1), Cells(i, 15)).Interior.ColorIndex = 3
            End If
        End If
        'Debug.Print Cells(i, 2).Value
    Next
    
    Workbooks(filename3).Activate

    Columns(2).ColumnWidth = 6
    Columns(3).ColumnWidth = 15
    Columns(7).ColumnWidth = 40
    Columns(17).ColumnWidth = 7
    Columns(18).ColumnWidth = 12
    Columns(5).ColumnWidth = 3.5
    Columns(6).ColumnWidth = 3
    Columns(10).ColumnWidth = 30
    Columns(11).ColumnWidth = 13
    rows(1).Delete
    
    
    ActiveWorkbook.SaveAs filename:=desktop_PATH & "\" & filename, FileFormat:=xlWorkbookNormal

    Workbooks(closefilename).Activate
    ActiveWorkbook.Close SaveChanges:=False
    Workbooks(closefilename2).Activate
    ActiveWorkbook.Close SaveChanges:=False

End Sub



Private Function 外部データ取り込み() As Boolean

    'MsgBox "データ出力のデータを選んでください。"
    Dim OpenFileName As String
    OpenFileName = Application.GetOpenFilename("CSVファイル,*.csv")
    If OpenFileName <> "False" Then
        'Workbooks.Open OpenFileName
        外部データ取り込み = True
    Else
        外部データ取り込み = False
        Exit Function
    End If
    Workbooks.Open OpenFileName
End Function


Private Function 外部データ取り込みfilename(OpenFileName As String) As Boolean

    If Dir(OpenFileName) <> "" Then
        'Workbooks.Open OpenFileName
        外部データ取り込みfilename = True
    Else
        外部データ取り込みfilename = False
        Exit Function
        
    End If
    Workbooks.Open OpenFileName
End Function



Private Function repeater(sex As Integer) As String

    If sex = 1 Then
        repeater = "RM"
        'Debug.Print "RM"
    ElseIf sex = 2 Then
        repeater = "RL"
        'Debug.Print "RL"
    End If

End Function

Private Function sinki(sex As Integer) As String

    If sex = 1 Then
        sinki = "M"
        'Debug.Print "M"
    ElseIf sex = 2 Then
        sinki = "L"
        'Debug.Print "L"
    End If

End Function
                    
